/* eslint-disable no-empty, no-unused-vars -- a stand-in that fails, or a call the browser refuses, is meant to pass in silence */
// Stand-ins for what an opaque origin is refused, run before anything else in
// a document the chat frames with one: a widget (buildHtmlSrcDoc.ts) and a
// connector's page (mcpApp/appDocument.ts). As the served-HTML bridge gives a
// report (`src/server/preview_proxy/bridge/opaque.js`, which `web/` cannot
// import, so this mirrors it): storage that lasts the document, IndexedDB
// reading as absent so a library keeps to localStorage, a cookie jar, and a
// Worker started from a blob of the document's own that loads the real script.
//
// Unlike a report's, localStorage writes reach the parent as `widget:storage`,
// which keeps them (`widgetStorage.ts`) and seeds the next load. A write
// another frame of the same document made (a widget's inline frame and its
// fullscreen copy) comes back as `widget:storageSync`, applied without being
// sent again and announced with a `storage` event, as a write from another tab
// would be.
//
// Everything from the first line opening `(function` on is the program the
// document carries (frameScripts.ts), called with the storage seed. ES5 apart
// from what every browser the app supports runs.
(function(SEED){
  var W=window;
  function post(m){try{if(W.parent!==W)W.parent.postMessage(m,'*');}catch(e){}}
  function standIn(f){try{f();}catch(e){}}
  function memoryStorage(items,initial,persist){
    if(initial)Object.keys(initial).forEach(function(k){items.set(k,String(initial[k]));});
    function put(key,value){key=String(key);value=String(value);items.set(key,value);if(persist)post({type:'widget:storage',key:key,value:value});}
    // A delete or clear is sent even when nothing here changes: the other
    // frame's write of the key can be kept by the parent and still on its way.
    function drop(key){key=String(key);items.delete(key);if(persist)post({type:'widget:storage',key:key,value:null});}
    var methods={
      getItem:function(key){var v=items.get(String(key));return v===undefined?null:v;},
      setItem:put,
      removeItem:drop,
      clear:function(){items.clear();if(persist)post({type:'widget:storage',clear:true});},
      key:function(i){var k=Array.from(items.keys())[i];return k===undefined?null:k;}
    };
    return new Proxy(methods,{
      get:function(t,key){if(key==='length')return items.size;if(key in t)return t[key];return typeof key==='string'?items.get(key):undefined;},
      set:function(t,key,value){put(key,value);return true;},
      has:function(t,key){return key in t||items.has(String(key));},
      deleteProperty:function(t,key){drop(key);return true;},
      ownKeys:function(){return Array.from(items.keys());},
      getOwnPropertyDescriptor:function(t,key){var v=items.get(String(key));return v===undefined?undefined:{value:v,enumerable:true,configurable:true,writable:true};}
    });
  }
  var refused=false;
  try{W.localStorage.getItem('');}catch(e){refused=true;}
  if(refused){
    var kept=new Map(),local=null;
    standIn(function(){local=memoryStorage(kept,SEED,true);Object.defineProperty(W,'localStorage',{configurable:true,value:local});});
    standIn(function(){Object.defineProperty(W,'sessionStorage',{configurable:true,value:memoryStorage(new Map(),null,false)});});
    standIn(function(){Object.defineProperty(W,'indexedDB',{configurable:true,value:undefined});});
    W.addEventListener('message',function(e){
      var d=e.data;
      if(e.source!==W.parent||!d||d.type!=='widget:storageSync'||!d.write)return;
      var w=d.write,key=null,was=null,now=null;
      if(w.clear===true){if(!kept.size)return;kept.clear();}
      else if(typeof w.key==='string'&&(typeof w.value==='string'||w.value===null)){
        key=w.key;was=kept.has(key)?kept.get(key):null;now=w.value;
        if(was===now)return;
        if(now===null)kept.delete(key);else kept.set(key,now);
      }else return;
      try{
        var ev=new StorageEvent('storage',{key:key,oldValue:was,newValue:now});
        // The init dictionary takes only a native Storage.
        try{Object.defineProperty(ev,'storageArea',{value:local});}catch(err){}
        W.dispatchEvent(ev);
      }catch(err){}
    });
  }
  // When a cookie's attributes end it, or null for one that lasts the document.
  function cookieEnd(attrs){
    var maxAge=null,expires=null;
    for(var i=0;i<attrs.length;i++){
      var at=attrs[i].indexOf('='),key=(at<0?attrs[i]:attrs[i].slice(0,at)).trim().toLowerCase(),val=at<0?'':attrs[i].slice(at+1).trim();
      if(key==='max-age'&&/^-?[0-9]+$/.test(val))maxAge=Number(val);
      else if(key==='expires'&&!isNaN(Date.parse(val)))expires=Date.parse(val);
    }
    return maxAge!==null?Date.now()+maxAge*1000:expires;
  }
  function cookiesKept(){
    try{document.cookie='__widget_cookie_check=1';var kept=document.cookie.indexOf('__widget_cookie_check=1')>=0;document.cookie='__widget_cookie_check=; max-age=0';return kept;}catch(e){return false;}
  }
  if(!cookiesKept())standIn(function(){
    var jar=new Map();
    function ended(c){return c.end!==null&&c.end<=Date.now();}
    Object.defineProperty(document,'cookie',{configurable:true,
      get:function(){
        jar.forEach(function(c,name){if(ended(c))jar.delete(name);});
        return Array.from(jar,function(p){return p[0]+'='+p[1].value;}).join('; ');
      },
      set:function(value){
        var parts=String(value).split(';'),at=parts[0].indexOf('='),name=(at<0?'':parts[0].slice(0,at)).trim();
        var c={value:parts[0].slice(at+1).trim(),end:cookieEnd(parts.slice(1))};
        if(ended(c))jar.delete(name);else jar.set(name,c);
      }
    });
  });
  if(W.origin==='null'&&typeof W.Worker==='function')standIn(function(){
    var Native=W.Worker;
    function prelude(script,module){
      function resolve(u){try{return new URL(String(u),script).href;}catch(e){return u;}}
      var f=self.fetch;
      if(f)self.fetch=function(input,init){return f.call(self,typeof input==='string'||input instanceof URL?resolve(input):input,init);};
      var imp=self.importScripts;
      self.importScripts=function(){return imp.apply(self,Array.prototype.map.call(arguments,resolve));};
      if(!module)return imp(script);
      // A message posted before the module has run finds no handler and is
      // lost: hold each one, ahead of any listener, until it has.
      var held=[];
      function hold(e){e.stopImmediatePropagation();held.push(e);}
      self.addEventListener('message',hold);
      import(script).then(function(){
        self.removeEventListener('message',hold);
        held.forEach(function(e){self.dispatchEvent(new MessageEvent('message',{data:e.data,ports:e.ports}));});
      },function(e){self.removeEventListener('message',hold);setTimeout(function(){throw e;});});
    }
    function Worker(script,options){
      var url=new URL(String(script),document.baseURI);
      if(url.protocol==='blob:'||url.protocol==='data:')return new Native(script,options);
      var o=Object.assign({},options),module=o.type==='module';
      o.type='classic';
      var source='('+String(prelude)+')('+JSON.stringify(url.href)+','+module+');';
      // The worker holds its script from construction, so the URL can go.
      var blob=URL.createObjectURL(new Blob([source],{type:'text/javascript'}));
      try{return new Native(blob,o);}finally{URL.revokeObjectURL(blob);}
    }
    Worker.prototype=Native.prototype;
    W.Worker=Worker;
  });
})
