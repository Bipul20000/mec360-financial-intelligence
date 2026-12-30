"use strict";
const $ = id => document.getElementById(id);
const state = {context:null, day:null, rows:[], selected:null, detail:null, page:"worklist",
  index:0, size:12, tab:"Details", generation:0};
const title = text => String(text ?? "Unknown").replaceAll("_"," ").toLowerCase()
  .replace(/\b\w/g,c=>c.toUpperCase());
function node(tag,text,cls) {
  const e=document.createElement(tag); if(text!==undefined)e.textContent=text;
  if(cls)e.className=cls; return e;
}
function add(parent,tag,text,cls){const e=node(tag,text,cls);parent.append(e);return e;}
function button(parent,text,click,cls){const b=add(parent,"button",text,cls);b.type="button";b.addEventListener("click",click);return b;}
function clear(el){el.replaceChildren();}
function badge(parent,value){return add(parent,"span",title(value),"badge "+String(value).toLowerCase());}
function notice(message,error=false){$("notice").hidden=!message;$("notice").textContent=message||"";
  $("notice").classList.toggle("error",error);}
function money(paise){
  if(paise===null||paise===undefined)return "Missing";
  if(!Number.isSafeInteger(paise))return "Unavailable";
  const n=BigInt(paise), abs=n<0n?-n:n;
  return (n<0n?"−":"")+"₹"+(abs/100n).toLocaleString("en-IN")+"."+String(abs%100n).padStart(2,"0");
}
function formattedDate(value,withTime=false){
  if(!value)return "Unknown";
  const date=new Date(value);if(Number.isNaN(date.getTime()))return value;
  return new Intl.DateTimeFormat("en-IN",{timeZone:"Asia/Kolkata",day:"2-digit",month:"short",
    year:"numeric",...(withTime?{hour:"2-digit",minute:"2-digit"}:{})}).format(date);
}
async function api(path,body){
  const options={credentials:"same-origin",headers:{}};
  if(body!==undefined){options.method="POST";options.headers["Content-Type"]="application/json";
    if(state.context)options.headers["X-MEC360-CSRF"]=state.context.user.csrf;
    options.body=JSON.stringify(body);}
  const r=await fetch(path,options);const data=await r.json();
  if(!r.ok){if(r.status===401&&path!=="/api/login")showLogin();
    throw new Error(typeof data.detail==="string"?data.detail:"Request could not be validated.");}
  return data;
}
const withDay=path=>path+"?business_date="+encodeURIComponent(state.day);
function showLogin(){$("workspace").hidden=true;$("login-view").hidden=false;state.context=null;
  state.generation++;state.rows=[];state.selected=null;state.detail=null;clear($("messages"));}
async function openWorkspace(){
  state.context=await api("/api/context");$("login-view").hidden=true;$("workspace").hidden=false;
  $("identity").textContent=state.context.user.username+" · "+title(state.context.user.role);
  clear($("date-select"));clear($("team"));add($("team"),"option","Team: All").value="";
  state.context.teams.forEach(t=>{add($("team"),"option",title(t)).value=t;});
  state.context.dates.forEach(d=>{add($("date-select"),"option",d).value=d;});
  state.day=state.context.dates[0]||null;$("date-select").disabled=!state.day;state.index=0;
  go("worklist");if(state.day)await refresh();else notice("No retained publication is available.");
}
$("login-form").addEventListener("submit",async e=>{
  e.preventDefault();const form=new FormData(e.target);$("login-error").textContent="";
  const submit=e.target.querySelector("button");submit.disabled=true;
  try{await api("/api/login",{username:form.get("username"),password:form.get("password")});
    e.target.reset();await openWorkspace();}catch(err){$("login-error").textContent=err.message;}
  finally{submit.disabled=false;}
});
$("logout").addEventListener("click",async()=>{try{await api("/api/logout",{});showLogin();}
  catch(e){notice(e.message,true);}});
$("date-select").addEventListener("change",()=>{state.day=$("date-select").value;state.selected=null;
  state.detail=null;state.index=0;clear($("messages"));refresh();});
$("refresh").addEventListener("click",()=>refresh());
async function refresh(){
  if(!state.day)return;
  const gen=++state.generation;const old=state.selected;
  $("refresh").disabled=true;
  try{
    const [list,status]=await Promise.all([api(withDay("/api/worklist")),api(withDay("/api/status"))]);
    if(gen!==state.generation)return;
    state.rows=list.cases;renderMetrics(list.synchronized?list.counts:{});renderReadiness(status,list);
    const selected=old&&state.rows.find(r=>r.case_id===old);
    state.selected=selected?old:null;renderList();
    if(selected)await selectCase(old);else if(state.page==="worklist"&&state.rows.length)
      await selectCase(state.rows[0].case_id);
    else renderDetail();
  }catch(e){if(gen===state.generation)notice(e.message,true);}
  finally{$("refresh").disabled=false;}
}
function renderMetrics(c){
  clear($("metrics"));[["Open cases",c.open],["High priority",c.high],
    ["Awaiting verification",c.awaiting],["Ready to close",c.ready]].forEach(([name,value])=>{
      const m=add($("metrics"),"div",undefined,"metric");add(m,"span",name);add(m,"strong",value??"—");
    });
}
function renderReadiness(s,list){
  clear($("readiness"));add($("readiness"),"strong",s.publication?
    "Verified retained publication · Revision "+s.publication.revision:"Publication unavailable");
  add($("readiness"),"span",s.publication? s.publication.obligations+" obligations · "+s.publication.exceptions+" exceptions":"");
  add($("readiness"),"span","Watchdog: "+(s.monitor_current?title(s.pipeline):"Not current"));
  if(s.observed_at)add($("readiness"),"span","Observed "+formattedDate(s.observed_at,true)+" IST");
  if(state.context.can_import && s.publication){
    button($("readiness"),"Sync verified cases",async()=>{
      try{const r=await api("/api/import",{business_date:state.day});
        notice(r.replayed?"Cases already synchronized.":"Verified case synchronization complete.");
        await refresh();}catch(e){notice(e.message,true);}
    },"outline");
  }
  if(!list.synchronized)add($("readiness"),"span","Cases for this date are not synchronized.");
}
function go(page){
  state.page=page;state.index=0;
  $("list-page").hidden=!["worklist","reviews"].includes(page);
  $("assistant-page").hidden=page!=="assistant";$("help-page").hidden=page!=="help";
  document.querySelectorAll("[data-page]").forEach(b=>b.classList.toggle("active",b.dataset.page===page));
  const labels={worklist:["Exception worklist","Reconciliation exceptions requiring investigation and resolution."],
    reviews:["Review queue","Verified clear obligations and cases awaiting verification."],
    assistant:["Analyst assistant","Ask questions about local case evidence."],
    help:["Help & definitions","How to operate the finance workspace."]};
  $("page-title").textContent=labels[page][0];$("page-description").textContent=labels[page][1];
  if(["worklist","reviews"].includes(page)){
    renderList();renderDetail();
    if(page==="reviews"&&!filtered().some(r=>r.case_id===state.selected)){
      state.selected=null;state.detail=null;renderDetail();
      const first=filtered()[0];if(first)selectCase(first.case_id);
    }
  }
  $("assistant-context").textContent=state.detail?"Selected: "+state.detail.case.obligation_id:"No case selected; questions use your chosen date.";
}
document.querySelectorAll("[data-page]").forEach(b=>b.addEventListener("click",()=>go(b.dataset.page)));
function filtered(){
  const search=$("search").value.trim().toLowerCase();
  return state.rows.filter(r=>(state.page!=="reviews"||["READY_TO_CLOSE","AWAITING_VERIFICATION"].includes(r.state))
    &&(!search||r.obligation_id.toLowerCase().includes(search)||r.case_id.includes(search))
    &&(!$("priority").value||r.priority===$("priority").value)
    &&(!$("team").value||r.assigned_team===$("team").value)
    &&(!$("state").value||r.state===$("state").value));
}
function renderList(){
  const rows=filtered();const pages=Math.max(1,Math.ceil(rows.length/state.size));state.index=Math.min(state.index,pages-1);
  clear($("case-rows"));const start=state.index*state.size;
  rows.slice(start,start+state.size).forEach(r=>{
    const tr=add($("case-rows"),"tr");tr.classList.toggle("selected",state.selected===r.case_id);
    const id=add(tr,"td");button(id,r.obligation_id,()=>selectCase(r.case_id));
    badge(add(tr,"td"),r.priority);add(tr,"td",title(r.assigned_team));
    badge(add(tr,"td"),r.state);add(tr,"td",formattedDate(r.deadline),r.overdue?"danger":"");
    tr.addEventListener("click",e=>{if(e.target.tagName!=="BUTTON")selectCase(r.case_id);});
  });
  $("empty").hidden=rows.length>0;$("empty").textContent=state.page==="reviews"?
    "No cases currently require verification or review.": "No cases match your filters.";
  $("page-count").textContent=rows.length? (start+1)+"–"+Math.min(start+state.size,rows.length)+" of "+rows.length:"0 cases";
  $("page-number").textContent=(state.index+1)+" / "+pages;$("previous").disabled=state.index===0;$("next").disabled=state.index>=pages-1;
}
["search","team","priority","state"].forEach(id=>$(id).addEventListener(id==="search"?"input":"change",()=>{state.index=0;renderList();}));
$("previous").addEventListener("click",()=>{state.index--;renderList();});
$("next").addEventListener("click",()=>{state.index++;renderList();});
async function selectCase(id){
  state.selected=id;state.detail=null;renderList();renderDetail();const day=state.day;
  try{const d=await api(withDay("/api/cases/"+encodeURIComponent(id)));
    if(state.selected!==id||state.day!==day)return;state.detail=d;state.tab="Details";renderDetail();}
  catch(e){notice(e.message,true);}
}
function renderDetail(){
  const container=$("detail-content");clear(container);
  $("detail-empty").hidden=!!state.detail;container.hidden=!state.detail;
  if(!state.detail){$("detail-empty").textContent=state.selected?"Loading investigation…":"Select a case to inspect its verified financial evidence.";return;}
  const d=state.detail,r=d.case,f=r.finding;
  const head=add(container,"div",undefined,"detail-head"), heading=add(head,"div",undefined,"detail-title");
  add(heading,"h2",r.obligation_id);badge(heading,r.priority);badge(heading,r.state);
  add(head,"p",title(r.assigned_team)+" · Evidence revision "+r.finding_revision+" · Case version "+r.version);
  const tabs=add(container,"div",undefined,"tabs");["Details","Evidence & RCA","Audit timeline"].forEach(t=>{
    const b=button(tabs,t,()=>{state.tab=t;renderDetail();});b.classList.toggle("active",state.tab===t);});
  const body=add(container,"div",undefined,"detail-body");
  if(state.tab==="Audit timeline"){
    const ul=add(body,"ul",undefined,"timeline");
    d.history.slice().reverse().forEach(h=>{const li=add(ul,"li");add(li,"strong",title(h.event));
      add(li,"p",h.actor+" · "+formattedDate(h.at,true)+" IST");if(h.note)add(li,"p",h.note);});
    return;
  }
  if(state.tab==="Evidence & RCA"){
    add(body,"h3","Verified finding evidence");add(body,"p","Publication "+r.publication_id,"small");
    add(body,"p","Finding revision "+r.finding_revision+" · Evidence "+title(r.evidence_state),"small");
    add(body,"h3","Latest investigation attempt");badge(body,d.rca.latest_status);
    if(d.rca.pending_reason)add(body,"p",d.rca.pending_reason,"small");
    if(d.rca.completed){const c=d.rca.completed;add(body,"h3","Completed assessment (advisory)");
      add(body,"p",c.summary||"No summary");add(body,"p","Confidence: "+title(c.confidence)+" · Cause: "+title(c.cause_status),"small");
      c.findings.forEach(x=>add(body,"p",x.statement+" · Evidence: "+(x.evidence_ids||[]).join(", "),"evidence-row"));
      c.recommendations.forEach(x=>add(body,"p",x,"evidence-row"));add(body,"p","Report reference: "+c.report_id,"small");
    }else add(body,"p","No completed model assessment available. Use the rule-based checks in Details.","small");
    return;
  }
  const amounts=add(body,"div",undefined,"amounts");
  const gap=f.expected_paise!=null&&f.invoiced_paise!=null?f.expected_paise-f.invoiced_paise:null;
  [["Expected amount",f.expected_paise],["Invoiced amount",f.invoiced_paise],
    ["Posted amount",f.posted_paise],["Invoice gap (expected − invoiced)",gap]].forEach(([k,v])=>{
      const a=add(amounts,"div",undefined,"amount");add(a,"span",k);add(a,"strong",money(v),k.startsWith("Invoice gap")&&v?"danger":"");
    });
  add(body,"h3","Exception codes");if(!d.rules.length)add(body,"p","No exception codes in current verified finding.","small");
  d.rules.forEach(rule=>{const e=add(body,"div",undefined,"evidence-row");add(e,"strong",title(rule.code));
    add(e,"p",rule.action);add(e,"p","Verify: "+rule.validation,"small");});
  if(r.evidence_state==="ABSENT")add(body,"p","Obligation missing from latest revision; not proof of correction.","review-alert");
  if(d.review_requested)add(body,"p","Independent review requested. Any case update invalidates this request.","review-alert");
  const area=add(body,"div",undefined,"action-area");
  const allowed=state.context.actions;
  const can=action=>allowed.includes(action);
  const valid=[];
  if(can("start")&&r.state==="OPEN")valid.push(["start","Start investigation"]);
  if(can("submit")&&r.state==="IN_PROGRESS")valid.push(["submit","Submit for verification"]);
  if(can("request_review")&&r.state==="READY_TO_CLOSE"&&!d.review_requested)valid.push(["request_review","Request review"]);
  if(d.review_requested&&d.reviewer_excluded!=="product:"+state.context.user.username){
    if(can("close"))valid.push(["close","Approve & close"]);
    if(can("reject_review"))valid.push(["reject_review","Reject review"]);}
  if(can("note"))valid.push(["note","Add note"]);
  if(can("assign")&&r.state!=="CLOSED")valid.push(["assign","Reassign"]);
  if(valid.length){
    const label=add(area,"label","Audit note (required)");label.htmlFor="case-note";
    const note=add(area,"textarea");note.id="case-note";note.maxLength=500;note.placeholder="Record investigation, evidence reference or reason for action";
    let team=null;if(valid.some(([a])=>a==="assign")){
      const l=add(area,"label","Assignment team");l.htmlFor="assign-team";team=add(area,"select");team.id="assign-team";
      state.context.teams.forEach(t=>{const opt=add(team,"option",title(t));opt.value=t;opt.selected=t===r.assigned_team;});
    }
    const controls=add(area,"div",undefined,"action-buttons");
    valid.forEach(([key,label])=>button(controls,label,async()=>{
      if(!note.value.trim()){notice("Enter an audit note before taking action.",true);note.focus();return;}
      if(key==="close"&&!window.confirm("Close this independently reviewed case? No financial records will change."))return;
      const old=state.selected,day=state.day;
      [...controls.children].forEach(b=>b.disabled=true);
      try{
        await api("/api/cases/"+r.case_id+"/actions",{business_date:day,version:r.version,
          action:key,note:note.value.trim(),team:key==="assign"?team.value:null});
        notice(label+" completed. Audit history updated.");await refresh();if(state.selected===old){state.tab="Audit timeline";renderDetail();}
      }catch(e){notice(e.message,true);[...controls.children].forEach(b=>b.disabled=false);}
    },["start","submit","request_review","close"].includes(key)?"primary":"outline"));
  }else add(area,"p","No case actions available for your role or current state.","small");
  button(area,"Ask about this case",()=>{go("assistant");ask("Explain this case");},"outline");
  const meta=add(body,"dl",undefined,"metadata");
  [["Due",formattedDate(r.deadline,true)+" IST"],["Last updated",formattedDate(r.updated_at,true)+" IST"],
    ["Case identity",r.case_id],["Evidence status",title(r.evidence_state)]].forEach(([k,v])=>{
      const b=add(meta,"div");add(b,"dt",k);add(b,"dd",v);});
}
async function ask(q){
  if(!state.day){notice("Choose a business date.",true);return;}
  const input=$("question"),form=$("ask-form"),submit=form.querySelector("button");
  submit.disabled=true;add($("messages"),"div",q,"message user");input.value="";
  try{const r=await api("/api/assistant",{business_date:state.day,question:q,case_id:state.selected});
    const message=add($("messages"),"div",r.answer,"message");add(message,"span","Source: "+r.source,"source");
  }catch(e){add($("messages"),"div",e.message,"message error");}
  finally{submit.disabled=false;}
}
$("ask-form").addEventListener("submit",e=>{e.preventDefault();const q=$("question").value.trim();if(q)ask(q);});
document.querySelectorAll("[data-question]").forEach(b=>b.addEventListener("click",()=>ask(b.dataset.question)));
openWorkspace().catch(()=>showLogin());
