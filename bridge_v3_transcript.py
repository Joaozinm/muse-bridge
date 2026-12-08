#!/usr/bin/env python3
"""Pagina /transcript da ponte v3 — modulo NOVO, biblioteca padrao apenas.

Diferenca para a v2: um seletor de sessao no topo. A pagina lista as
sessoes em /sessions, deixa a Muse trocar entre elas sem recarregar, e
passa a pedir eventos/status/pendentes da sessao escolhida
(/sessions/{id}/events, /sessions/{id}/status, /sessions/{id}/pending).
Se /sessions falhar (servidor v2 antigo), cai para os endpoints legados
sem id, que resolvem para a sessao default.

O HTML/JS abaixo e autoral e autocontido (sem recurso externo).
"""


def render_transcript_html(sessions, default_name="default"):
    """-> pagina HTML. `sessions` e a lista de status_dicts do gerenciador
    (pode estar vazia: a pagina busca /sessions sozinha ao carregar)."""
    options = []
    for s in sessions or []:
        name = s.get("name", "")
        sel = " selected" if name == default_name else ""
        options.append('<option value="%s"%s>%s%s</option>'
                       % (name, sel, name,
                          " (morta)" if not s.get("alive") else ""))
    if not options:
        options.append('<option value="default" selected>default</option>')
    return r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Ponte Muse &#8596; Claude Code &mdash; v3 multi-sess&atilde;o</title>
<style>
*{box-sizing:border-box}
body{margin:0;font-family:system-ui,-apple-system,'Segoe UI',Roboto,sans-serif;background:#0f1115;color:#e8eaf0}
header{position:sticky;top:0;background:#171a21;border-bottom:1px solid #2a2f3a;padding:10px 14px;display:flex;align-items:center;gap:10px;z-index:10;flex-wrap:wrap}
header h1{font-size:15px;margin:0;font-weight:600}
#st{font-size:12px;color:#9aa3b2;font-family:monospace}
header select{background:#232833;color:#e8eaf0;border:1px solid #39414f;border-radius:8px;padding:6px 8px;font-size:13px}
header a{color:#7c6cf0;font-size:13px;text-decoration:none}
#pauseBtn{margin-left:auto;background:#232833;color:#e8eaf0;border:1px solid #39414f;border-radius:8px;padding:6px 12px;font-size:13px;cursor:pointer}
#pending{display:none;max-width:860px;margin:12px auto 0;background:#2a2110;border:1px solid #8a6d1f;border-radius:12px;padding:10px 12px;font-size:13px;line-height:1.5}
#pending b{color:#f0c44c}
#pending pre{white-space:pre-wrap;overflow-wrap:break-word;font-size:12px;color:#d8c58a;margin:6px 0 0}
#log{max-width:860px;margin:0 auto;padding:14px 12px 60px}
.msg{border-radius:12px;padding:10px 12px;margin:10px 0;background:#171a21;border:1px solid #2a2f3a}
.msg .meta{display:flex;justify-content:space-between;margin-bottom:6px;font-size:12px}
.who{font-weight:700}
.ts{color:#8b93a5;font-family:monospace}
.msg.muse{border-left:3px solid #7c6cf0}
.msg.muse .who{color:#b3a7ff}
.msg.claude{border-left:3px solid #4caf7d}
.msg.claude .who{color:#7fd6a4}
.msg.result-ok{border-left:3px solid #4caf7d;background:#14231b}
.msg.result-err{border-left:3px solid #e05c5c;background:#2a1616}
.msg.sys{background:transparent;border:1px dashed #39414f;text-align:center;font-size:13px;color:#9aa3b2}
.msg .body{font-size:14px;line-height:1.55;overflow-wrap:break-word}
.msg .body p{margin:0 0 8px}
.msg .body pre{background:#0b0d11;border-radius:8px;padding:8px;overflow-x:auto;font-size:12px}
.msg .body code{font-family:monospace;font-size:13px}
details.tool{margin:6px 0;font-size:13px;color:#9aa3b2}
details.tool summary{cursor:pointer}
.rmeta{font-size:12px;color:#8b93a5;margin-bottom:6px}
.deny{background:#2a2110;border:1px solid #8a6d1f;border-radius:8px;padding:6px 8px;margin:0 0 8px;font-size:13px}
.deny b{color:#f0c44c}
.deny pre{white-space:pre-wrap;font-size:12px;color:#d8c58a;margin:4px 0 0}
.empty{color:#8b93a5;text-align:center;margin-top:40px;font-size:14px}
</style>
</head>
<body>
<header>
<h1>&#128268; Ponte Muse &#8596; Claude Code &mdash; v3</h1>
<label for="sess" style="font-size:13px;color:#9aa3b2">sess&atilde;o</label>
<select id="sess">
__OPTIONS__
</select>
<span id="st">conectando&hellip;</span>
<a href="/sessions" target="_blank">/sessions</a>
<button id="pauseBtn">&#10074;&#10074; pausar</button>
</header>
<div id="pending"></div>
<main id="log"><div class="empty" id="empty">carregando hist&oacute;rico&hellip;</div></main>
<script>
var since=0, paused=false, busy=false, session='default', multi=true;
var sessEl=document.getElementById('sess');
function base(){ return multi ? ('/sessions/'+encodeURIComponent(session)) : ''; }
function esc(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function fmt(s){return esc(s).replace(/\n/g,'<br>');}
function hhmmss(ts){try{return new Date(ts*1000).toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit',second:'2-digit'});}catch(e){return '';}}
function addMsg(cls,who,html,ts){
  if(paused)return;
  var empty=document.getElementById('empty'); if(empty)empty.remove();
  var log=document.getElementById('log');
  var div=document.createElement('div');
  div.className='msg '+cls;
  div.innerHTML='<div class="meta"><span class="who">'+who+'</span><span class="ts">'+(ts?hhmmss(ts):'')+'</span></div><div class="body">'+html+'</div>';
  log.appendChild(div);
  window.scrollTo(0,document.body.scrollHeight);
}
function render(ev){
  var t=ev.type;
  if(t==='user'){
    var c=(ev.message||{}).content||'';
    addMsg('muse','Muse',fmt(typeof c==='string'?c:JSON.stringify(c)),ev.ts);
  }else if(t==='assistant'){
    var blocks=((ev.message||{}).content)||[], html='';
    for(var i=0;i<blocks.length;i++){var b=blocks[i];
      if(b.type==='text'&&b.text)html+='<p>'+fmt(b.text)+'</p>';
      else if(b.type==='tool_use')html+='<details class="tool"><summary>&#128295; '+esc(b.name||'tool')+'</summary><pre>'+fmt(JSON.stringify(b.input||{},null,1).slice(0,800))+'</pre></details>';
    }
    if(html)addMsg('claude','Claude Code',html,ev.ts);
  }else if(t==='result'){
    var ok=(ev.subtype||'success')==='success';
    var meta='dura&ccedil;&atilde;o '+Math.round((ev.duration_ms||0)/1000)+'s'+(ev.total_cost_usd?' &middot; $'+Number(ev.total_cost_usd).toFixed(2):'');
    var pd=ev.permission_denials, den='';
    if(!Array.isArray(pd))den='<div class="rmeta">permiss&otilde;es negadas: n&atilde;o reportado</div>';
    else if(pd.length)den='<div class="deny"><b>&#9888; '+pd.length+' permiss&atilde;o(&otilde;es) negada(s)</b><pre>'+fmt(JSON.stringify(pd,null,1).slice(0,1200))+'</pre></div>';
    addMsg(ok?'result-ok':'result-err','Resultado '+(ok?'&#10003;':'&#10007;'),
      '<div class="rmeta">'+meta+'</div>'+den+'<p>'+fmt(ev.result||'(sem texto)')+'</p>',ev.ts);
  }else if(t==='system'&&(ev.subtype==='init'||ev.subtype==='restart')){
    addMsg('sys','Sistema',ev.subtype==='init'?'Sess&atilde;o iniciada &middot; <code>'+esc(ev.session_id||'')+'</code>':'Sess&atilde;o reiniciada',ev.ts);
  }else if(t==='control_request'){
    addMsg('sys','Sistema','&#9203; Aguardando decis&atilde;o: <code>'+esc(ev.request_id||'')+'</code>',ev.ts);
  }else if(t==='bridge_alert'){
    addMsg(ev.level==='info'?'sys':'result-err','Ponte &middot; '+esc(ev.kind||'alerta'),fmt(ev.message||''),ev.ts);
  }
}
async function poll(){
  if(busy)return; busy=true;
  try{
    var r=await fetch(base()+'/events?since='+since+'&timeout=25');
    var d=await r.json();
    var evs=d.events||[];
    for(var i=0;i<evs.length;i++){var ev=evs[i]; if(ev.seq>since)since=ev.seq; render(ev);}
  }catch(e){}
  busy=false;
  setTimeout(poll,400);
}
async function status(){
  try{
    var r=await fetch(base()+'/status'); var s=await r.json();
    document.getElementById('st').textContent=(s.alive?'\u25CF sess\u00E3o viva':'\u25CB sess\u00E3o morta')+(s.session_id?' \u00B7 '+s.session_id.slice(0,8)+'\u2026':'')+(s.pending?' \u00B7 '+s.pending+' pendente(s)':'')+(function(l){l=l||{};if(l.status==='warning')return ' \u00B7 \u26A0 login expira em '+l.days_left+' dias';if(l.status==='expired'||l.status==='logged_out')return ' \u00B7 \u26D4 login '+l.status;return '';})(s.login);
  }catch(e){document.getElementById('st').textContent='sem conex\u00E3o';}
  setTimeout(status,10000);
}
async function pending(){
  try{
    var r=await fetch(base()+'/pending'); var d=await r.json();
    var box=document.getElementById('pending');
    if(d.pending&&d.pending.length){
      var p=d.pending[0];
      box.style.display='block';
      box.innerHTML='<b>&#9203; Aguardando decis&atilde;o da Muse</b> ('+d.pending.length+' pendente(s)) &middot; id <code>'+esc(p.request_id||'')+'</code><pre>'+fmt(JSON.stringify(p,null,1).slice(0,600))+'</pre>';
    }else{box.style.display='none';}
  }catch(e){}
  setTimeout(pending,5000);
}
async function loadSessions(){
  try{
    var r=await fetch('/sessions'); var d=await r.json();
    var list=d.sessions||[];
    if(list.length){
      multi=true;
      var cur=sessEl.value;
      sessEl.innerHTML='';
      list.forEach(function(s){
        var o=document.createElement('option');
        o.value=s.name; o.textContent=s.name+(s.alive?'':' (morta)');
        if(s.name===cur)o.selected=true;
        sessEl.appendChild(o);
      });
      if(!sessEl.value)sessEl.value=list[0].name;
      session=sessEl.value;
    }
  }catch(e){ multi=false; }
  setTimeout(loadSessions,15000);
}
sessEl.onchange=function(){
  session=sessEl.value; since=0;
  document.getElementById('log').innerHTML='<div class="empty" id="empty">carregando hist&oacute;rico da sess&atilde;o '+esc(session)+'&hellip;</div>';
};
document.getElementById('pauseBtn').onclick=function(){
  paused=!paused; this.innerHTML=paused?'&#9654; retomar':'&#10074;&#10074; pausar';
};
session=sessEl.value||'default';
loadSessions(); status(); poll(); pending();
</script>
</body>
</html>
""".replace("__OPTIONS__", "\n".join(options))
