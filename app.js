const $=id=>document.getElementById(id), fmt=x=>x==null?"--":Number(x).toFixed(2);
function render(s){
 $("status").textContent=s.status||"UNKNOWN"; $("engine").textContent=s.status||"UNKNOWN";
 $("price").textContent=fmt(s.last); $("bid").textContent=fmt(s.bid); $("ask").textContent=fmt(s.ask);
 $("spread").textContent=fmt(s.spread); $("age").textContent=s.quote_age==null?"--":s.quote_age.toFixed(1)+"s";
 $("bias").textContent=s.bias||"UNKNOWN"; $("error").textContent=s.last_error||"No errors reported.";
 $("updated").textContent=s.updated?"Updated "+new Date(s.updated).toLocaleString():"";
 const p=s.setup;
 $("setupStatus").textContent=p?.status||"SCANNING";
 $("setupText").textContent=p?`${p.direction} candidate · waiting for exact price ${fmt(p.entry)}. Setup expires if structural stop is breached or conditions change.`:"No valid setup. Scanning for the next qualifying structure.";
 $("direction").textContent=p?.direction||"--"; $("entry").textContent=fmt(p?.entry); $("sl").textContent=fmt(p?.sl);
 $("tp1").textContent=fmt(p?.tp1); $("tp2").textContent=fmt(p?.tp2); $("rr").textContent=p?`1:${p.rr1} / 1:${p.rr2}`:"--";
 const sig=s.signal; $("signalStatus").textContent=sig?"TRIGGERED":"NONE";
 $("signalText").textContent=sig?`${sig.direction} · Entry ${fmt(sig.entry)} · SL ${fmt(sig.sl)} · TP1 ${fmt(sig.tp1)} · TP2 ${fmt(sig.tp2)} · triggered ${new Date(sig.triggered).toLocaleString()}`:"No confirmed entry yet. The engine will keep scanning.";
}
async function boot(){try{const r=await fetch("/api/state");render(await r.json())}catch(e){$("error").textContent=e.message}
 const proto=location.protocol==="https:"?"wss":"ws"; const ws=new WebSocket(`${proto}://${location.host}/ws`);
 ws.onmessage=e=>{const m=JSON.parse(e.data);if(m.type==="state")render(m.data)};
 ws.onclose=()=>{ $("status").textContent="RECONNECTING";setTimeout(boot,3000)};
}
if("serviceWorker" in navigator) navigator.serviceWorker.register("/static/sw.js").catch(()=>{});
boot();
