/* helpers/dom.js – small DOM utils */
(function(){ const $=(id,root=document)=>root.getElementById?root.getElementById(id):document.getElementById(id);
  const qs=(s,root=document)=>root.querySelector(s); const qsa=(s,root=document)=>Array.from(root.querySelectorAll(s));
  function on(el,ev,fn,opt){ if(el) el.addEventListener(ev,fn,opt||false); }
  let toastTimer;
  function toast(msg, ok=true){
    const text=String(msg ?? "").trim();
    if(!text) return;
    let el=qs(".save-toast");
    if(!el){
      el=document.createElement("div");
      el.className="save-toast hide";
      el.setAttribute("aria-live","polite");
      el.setAttribute("role","status");
      el.innerHTML='<span class="save-toast-icon material-symbols-rounded" aria-hidden="true"></span><span class="save-toast-text"></span>';
      document.body.appendChild(el);
    }
    qs(".save-toast-icon",el).textContent=ok?"check_circle":"error";
    qs(".save-toast-text",el).textContent=text;
    el.classList.toggle("error",!ok);
    el.classList.remove("hide");
    clearTimeout(toastTimer);
    toastTimer=setTimeout(()=>el.classList.add("hide"),Math.max(ok?3000:6000,text.length*60));
  }
  function fixLabels(root=document){ let uid=0; qsa("label",root).forEach(l=>{ if(l.hasAttribute("for")) return; const owned=l.querySelector("input,select,textarea"); if(owned) return; let c=l.nextElementSibling; while(c && !c.matches?.("input,select,textarea")) c=c.nextElementSibling; if(!c) c=l.parentElement?.querySelector?.("input,select,textarea"); if(!c) return; if(!c.id) c.id="auto_lbl_"+(++uid); l.setAttribute("for",c.id); }); }
  window.cxToast=toast;
  (window.CW ||= {}); window.CW.DOM={$,qs,qsa,on,showToast:toast,fixFormLabels:fixLabels};
})();