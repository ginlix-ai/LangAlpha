/* eslint-disable no-empty -- a parent that cannot be told is gone, and a fragment that names nothing scrolls nowhere */
// Keeps a connector's page the one in its frame (mcpApp/appDocument.ts). A
// link would put another site there, answered by the chat as if it were the
// page, so it opens a tab; what leaves in spite of that says so first, before
// a script of the next document can run (useAppBridge.ts).
//
// A `#fragment` link scrolls here: in a srcdoc frame it resolves to the
// address of the app around it. The page's own handlers go first, and a link
// one of them took is left alone.
(function(){
  var W=window;
  // Kept for a return, the page comes back as it was.
  W.addEventListener('pagehide',function(e){if(!e.persisted)try{W.parent.postMessage({type:'mcp-app:left'},'*');}catch(err){}});
  W.addEventListener('click',function(e){
    var a=e.target&&e.target.closest&&e.target.closest('a[href],area[href]');
    if(e.defaultPrevented||!a)return;
    var raw=a.getAttribute('href').trim();
    if(raw.charAt(0)==='#'){
      e.preventDefault();
      var id=raw.slice(1),to=null;
      try{to=document.getElementById(decodeURIComponent(id));}catch(err){}
      if(to)to.scrollIntoView();
      else if(!id||id.toLowerCase()==='top')W.scrollTo(0,0);
    }else if(/^https?:/i.test(a.href)&&!a.hasAttribute('download')){
      e.preventDefault();
      W.open(a.href,'_blank','noopener,noreferrer');
    }
  });
})
