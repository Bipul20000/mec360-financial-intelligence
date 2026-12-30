"""MEC360 employee workspace. Local only, no financial record mutations."""

import argparse
import hmac
import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Literal

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from mec360 import cases
from mec360.case_policy import TEAMS
from mec360.case_source import read_verified
from mec360.operations_suite import _private_store
from mec360.product_auth import SESSION_SECONDS, Auth
from mec360.product_data import Workspace

ASSETS = Path(__file__).with_name("product_web")
COOKIE = "mec360_product_session"
PORT = 8095
ROOT = Path(__file__).resolve().parents[2]
CASE_PATTERN = r"^[0-9a-f]{64}$"
ACTIONS = {
    "analyst": {"start", "assign", "submit", "note", "request_review"},
    "reviewer": {"note", "close", "reject_review"},
    "manager": {"start", "assign", "submit", "note", "request_review", "close", "reject_review"},
    "engineer": set(),
}


class Login(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    password: str = Field(min_length=1, max_length=128)


class CaseAction(BaseModel):
    business_date: date
    version: int = Field(ge=1, strict=True)
    action: Literal["start", "assign", "submit", "note", "request_review", "close", "reject_review"]
    note: str = Field(min_length=1, max_length=500)
    team: str | None = None


class ImportDate(BaseModel):
    business_date: date


class Question(BaseModel):
    business_date: date
    question: str = Field(min_length=1, max_length=500)
    case_id: str | None = Field(default=None, pattern=CASE_PATTERN)


def create_app(data: Path = ROOT / "data", *, test_host: bool = False) -> FastAPI:
    auth = Auth(data / "product")
    auth.initialize()
    workspace = Workspace(data)
    app = FastAPI(
        title="MEC360 Finance Operations", docs_url=None, redoc_url=None, openapi_url=None
    )
    hosts = ["localhost", "127.0.0.1"]
    if test_host:
        hosts.append("testserver")
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=hosts)
    app.mount("/assets", StaticFiles(directory=ASSETS), name="assets")

    @app.middleware("http")
    async def security(request: Request, call_next):
        if request.method == "POST":
            origin = request.headers.get("origin")
            expected = f"{request.url.scheme}://{request.url.netloc}"
            if origin and origin != expected:
                return JSONResponse({"detail": "Origin not permitted"}, status_code=403)
            if not request.headers.get("content-type", "").startswith("application/json"):
                return JSONResponse({"detail": "JSON required"}, status_code=415)
            try:
                length = int(request.headers.get("content-length", "0"))
            except ValueError:
                return JSONResponse({"detail": "Invalid content length"}, status_code=400)
            if length < 0 or length > 8192:
                return JSONResponse({"detail": "Request too large"}, status_code=413)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; style-src 'self'; "
            "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; "
            "base-uri 'none'; form-action 'self'"
        )
        return response

    def employee(request: Request) -> dict:
        user = auth.session(request.cookies.get(COOKIE, ""))
        if user is None:
            raise HTTPException(401, "Sign in required")
        return user

    Employee = Annotated[dict, Depends(employee)]

    def mutate(request: Request, user: Employee) -> dict:
        if not hmac.compare_digest(
            request.headers.get("x-mec360-csrf", "").encode(), user["csrf"].encode()
        ):
            raise HTTPException(403, "Invalid session request token")
        return user

    MutatingEmployee = Annotated[dict, Depends(mutate)]

    @app.get("/")
    def home():
        return FileResponse(ASSETS / "index.html")

    @app.post("/api/login")
    def login(body: Login, response: Response):
        result = auth.login(body.username, body.password)
        if not result:
            raise HTTPException(401, "Invalid credentials or temporary login limit")
        token, _ = result
        response.set_cookie(
            COOKIE, token, httponly=True, samesite="strict", max_age=SESSION_SECONDS, path="/"
        )
        return auth.session(token)

    @app.post("/api/logout")
    def logout(request: Request, response: Response, _user: MutatingEmployee):
        auth.logout(request.cookies.get(COOKIE, ""))
        response.delete_cookie(COOKIE, path="/")
        return {"signed_out": True}

    @app.get("/api/context")
    def context(user: Employee):
        return {
            "user": user,
            "dates": workspace.dates(),
            "teams": TEAMS,
            "actions": sorted(ACTIONS[user["role"]]),
            "can_import": user["role"] in ("analyst", "manager"),
        }

    @app.get("/api/worklist")
    def worklist(business_date: date, _user: Employee):
        return workspace.worklist(business_date)

    @app.get("/api/status")
    def status(business_date: date, _user: Employee):
        return workspace.status(business_date)

    @app.get("/api/cases/{case_id}")
    def detail(case_id: str, business_date: date, _user: Employee):
        try:
            return workspace.case(business_date, case_id)
        except KeyError:
            raise HTTPException(404, "Case not found for selected business date") from None

    @app.post("/api/import")
    def import_cases(body: ImportDate, user: MutatingEmployee):
        if user["role"] not in ("analyst", "manager"):
            raise HTTPException(403, "Import requires analyst or manager")
        try:
            verified = read_verified(workspace.evidence, workspace.lake, body.business_date)
            _private_store(workspace.store)
            return cases.sync(workspace.store, verified, datetime.now(UTC))
        except (ValueError, OSError, sqlite3.Error):
            raise HTTPException(
                409, "No usable verified publication or case sync conflict"
            ) from None

    @app.post("/api/cases/{case_id}/actions")
    def action(case_id: str, body: CaseAction, user: MutatingEmployee):
        if body.action not in ACTIONS[user["role"]]:
            raise HTTPException(403, "Your role cannot perform this action")
        if (body.action == "assign" and body.team not in TEAMS) or (
            body.action != "assign" and body.team is not None
        ):
            raise HTTPException(422, "Select a valid assignment team only for reassign")
        try:
            workspace.case(body.business_date, case_id)
            if body.action in ("close", "request_review", "reject_review"):
                verified = read_verified(workspace.evidence, workspace.lake, body.business_date)
                cases.sync(workspace.store, verified, datetime.now(UTC))
            return cases.transition(
                workspace.store,
                body.business_date,
                case_id,
                body.version,
                body.action,
                "product:" + user["username"],
                body.note,
                datetime.now(UTC),
                body.team,
                require_independent_review=True,
            )
        except KeyError:
            raise HTTPException(404, "Case not found") from None
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
        except (OSError, sqlite3.Error):
            raise HTTPException(503, "Case evidence or storage unavailable") from None

    @app.post("/api/assistant")
    def assistant(body: Question, _user: MutatingEmployee):
        try:
            return workspace.answer(body.business_date, body.question, body.case_id)
        except KeyError:
            raise HTTPException(404, "Selected case not found") from None

    @app.exception_handler(sqlite3.Error)
    def database_error(_request, _exception):
        return JSONResponse({"detail": "Local evidence store unavailable"}, status_code=503)

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=PORT)
    args = parser.parse_args()
    app = create_app()
    print(f"MEC360 Finance Operations: http://127.0.0.1:{args.port}", flush=True)
    print("First-run local employee accounts: data/product/initial-credentials.txt", flush=True)
    uvicorn.run(app, host="127.0.0.1", port=args.port, access_log=False)


if __name__ == "__main__":
    main()
