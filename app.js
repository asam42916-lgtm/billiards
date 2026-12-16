(()=>{var Pp=Object.defineProperty;var Ip=(n,t)=>{for(var e in t)Pp(n,e,{get:t[e],enumerable:!0})};var Iu="billiards1/",Lu="billiards:";var Cc=new TextEncoder,Du=new TextDecoder,Nu={brokers:["wss://broker.hivemq.com:8884/mqtt","wss://broker.emqx.io:8084/mqtt","wss://test.mosquitto.org:8081/mqtt"],eager:2,ice:[{urls:"stun:stun.l.google.com:19302"},{urls:"stun:stun.cloudflare.com:3478"}]},fs=(n=10)=>[...crypto.getRandomValues(new Uint8Array(n))].map(t=>"23456789abcdefghjkmnpqrstuvwxyz"[t%31]).join(""),Pc=class{constructor(t,e,{onMsg:i,onUp:s,onDown:r}){Object.assign(this,{url:t,topic:e,onMsg:i,onUp:s,onDown:r}),this.up=!1,this.tries=0,this.dead=!1,this.open()}open(){if(this.dead)return;clearTimeout(this.retry);let t;try{t=new WebSocket(this.url,"mqtt")}catch{return this.again()}this.ws=t,t.binaryType="arraybuffer",this.buf=new Uint8Array(0),this.guard=setTimeout(()=>this.up||t.close(),14e3),t.onopen=()=>this.raw(16,[...Jo("MQTT"),4,2,0,40,...Jo("bil"+fs(14))]),t.onmessage=e=>this.feed(new Uint8Array(e.data)),t.onclose=()=>{this.ws===t&&(clearInterval(this.ping),clearTimeout(this.guard),this.up&&(this.up=!1,this.onDown?.()),this.again())},t.onerror=()=>{}}again(){this.dead||(this.retry=setTimeout(()=>this.open(),Math.min(1e3*1.7**this.tries++,15e3)))}kick(){this.dead||(!this.ws||this.ws.readyState>1?(this.tries=0,this.open()):this.up&&this.probe())}probe(){this.pong=!1,this.raw(192,[]),setTimeout(()=>{if(!this.pong&&this.up){let t=this.ws;this.up=!1,this.ws=null;try{t.close()}catch{}this.onDown?.(),this.tries=0,this.open()}},3500)}close(){this.dead=!0,clearInterval(this.ping),clearTimeout(this.retry),clearTimeout(this.guard);try{this.ws?.close()}catch{}}raw(t,e){if(this.ws?.readyState!==1)return;let i=[],s=e.length;do{let o=s%128;s>>=7,s&&(o|=128),i.push(o)}while(s);let r=new Uint8Array(1+i.length+e.length);r[0]=t,r.set(i,1),r.set(e,1+i.length),this.ws.send(r)}pub(t,e,i){if(!this.up)return!1;let s=Jo(t),r=new Uint8Array(s.length+e.length);return r.set(s),r.set(e,s.length),this.raw(i?49:48,r),!0}feed(t){let e=new Uint8Array(this.buf.length+t.length);e.set(this.buf),e.set(t,this.buf.length);let i=0;for(;e.length-i>=2;){let s=0,r=1,o=i+1,a;do{if(o>=e.length){this.buf=e.slice(i);return}a=e[o++],s+=(a&127)*r,r*=128}while(a&128);if(o+s>e.length)break;this.packet(e[i],e.subarray(o,o+s)),i=o+s}this.buf=e.slice(i)}packet(t,e){let i=t>>4;if(i===2){if(e[1])return this.ws.close();this.raw(130,[0,1,...Jo(this.topic+"/#"),0]),this.ping=setInterval(()=>this.raw(192,[]),25e3)}else if(i===9)this.up=!0,this.tries=0,clearTimeout(this.guard),this.onUp?.();else if(i===13)this.pong=!0;else if(i===3){let s=e[0]<<8|e[1];this.pong=!0,this.onMsg(Du.decode(e.subarray(2,2+s)),e.slice(2+s))}}},Jo=n=>{let t=Cc.encode(n);return[t.length>>8,t.length&255,...t]};async function Uu(n,t,{onJson:e,onAudio:i,onLink:s,cfg:r}){let o=async x=>new Uint8Array(await crypto.subtle.digest("SHA-256",Cc.encode(Lu+x+":"+n))),a=Iu+[...(await o("topic")).slice(0,12)].map(x=>x.toString(16).padStart(2,"0")).join(""),l=await crypto.subtle.importKey("raw",await o("key"),"AES-GCM",!1,["encrypt","decrypt"]),c=async x=>{let w=crypto.getRandomValues(new Uint8Array(12)),M=new Uint8Array(await crypto.subtle.encrypt({name:"AES-GCM",iv:w},l,x)),C=new Uint8Array(12+M.length);return C.set(w),C.set(M,12),C},h=async x=>new Uint8Array(await crypto.subtle.decrypt({name:"AES-GCM",iv:x.slice(0,12)},l,x.slice(12))),f=new Set,u=[];async function d(x,w){try{let M=await h(w),C=x.slice(a.length+1);if(C[0]==="a")return i?.(M,C.slice(2));let T=JSON.parse(Du.decode(M));if(T.f===t||f.has(T.q))return;f.add(T.q),f.size>400&&f.delete(f.values().next().value),e(T.k,T.d,T.f,T.r)}catch{}}let _=()=>s?.(u.filter(x=>x.up).length),S=x=>u.push(new Pc(x,a,{onMsg:d,onUp:()=>{_(),m.onUp?.()},onDown:_})),m={get online(){return u.some(x=>x.up)},get brokers(){return u.map((x,w)=>x.up?r.brokers.indexOf(x.url):-1).filter(x=>x>=0)},async send(x,w,M,C){let T=await c(Cc.encode(JSON.stringify({f:t,q:fs(8),k:x,d:w,r:M}))),p=`${a}/${C?x+"/"+M:x}`;for(let v of u)v.pub(p,T,!!C)},async audio(x,w,M){let C=await c(x),T=u.filter(A=>A.up),p=A=>r.brokers.indexOf(A.url),v=w.filter(A=>A.length);for(;v.length;){let A=T.map(E=>[E,v.filter(R=>R.includes(p(E))).length]).sort((E,R)=>R[1]-E[1])[0];if(!A?.[1])break;A[0].pub(a+"/a/"+M,C),v=v.filter(E=>!E.includes(p(A[0])))}},kick(){u.forEach(x=>x.kick())},close(){u.forEach(x=>x.close()),clearTimeout(g)}};r.brokers.slice(0,r.eager).forEach(S);let g=setTimeout(()=>{m.online||r.brokers.slice(r.eager).forEach(S)},6e3);return m}var Ic=[];for(let n=0,t=7;n<89;n++)Ic.push(Math.min(32767,Math.round(t))),t=Math.max(t+1,t*1.1);var Fu=[-1,-1,-1,-1,2,4,6,8],Ko=(n,t,e)=>n<t?t:n>e?e:n;function Lp(n){let t=n[0],e=20,i=new Uint8Array(4+n.length/2);i[0]=t&255,i[1]=t>>8&255,i[2]=e;for(let s=0;s<n.length;s++){let r=n[s]-t,o=0,a=Ic[e],l=a>>3;r<0&&(o=8,r=-r),r>=a&&(o|=4,r-=a,l+=a),r>=a>>1&&(o|=2,r-=a>>1,l+=a>>1),r>=a>>2&&(o|=1,l+=a>>2),t=Ko(o&8?t-l:t+l,-32768,32767),e=Ko(e+Fu[o&7],0,88),i[4+(s>>1)]|=s&1?o<<4:o}return i}function Dp(n){let t=(n[0]|n[1]<<8)<<16>>16,e=n[2],i=new Float32Array((n.length-4)*2);for(let s=0;s<i.length;s++){let r=n[4+(s>>1)]>>(s&1?4:0)&15,o=Ic[e],a=o>>3;r&4&&(a+=o),r&2&&(a+=o>>1),r&1&&(a+=o>>2),t=Ko(r&8?t-a:t+a,-32768,32767),e=Ko(e+Fu[r&7],0,88),i[s]=t/32768}return i}var Np=`registerProcessor('tap', class extends AudioWorkletProcessor{constructor(){super();this.o=new Int16Array(1600);this.n=0;this.s=0;this.c=0;this.t=0;this.k=sampleRate/16000}
process(i){const x=i[0][0];if(x)for(let j=0;j<x.length;j++){this.s+=x[j];this.c++;this.t++;if(this.t>=this.k){this.t-=this.k;const v=this.s/this.c;this.s=this.c=0;this.o[this.n++]=Math.max(-1,Math.min(1,v))*32767;if(this.n===1600){this.port.postMessage(this.o.slice());this.n=0}}}return true}})`;function Ou({me:n,canTalk:t,ice:e,send:i,relay:s,onChange:r}){let o="all",a=null,l=null,c=null,h=!1,f=null,u=null,d=0,_=0,S=!1,m=new Map,g=new Map,x=document.createElement("div");x.hidden=!0,document.body.append(x);let w=()=>r?.(),M=D=>o==="all"||D.mate,C=()=>{for(let D of m.values())D.sender?.replaceTrack(c&&M(D)?c:null).catch(()=>{})};function T(){let D=!a;if(a??(a=new(window.AudioContext||window.webkitAudioContext)),a.state!=="running"&&a.resume().catch(()=>{}),D)for(let U of m.values())U.watch();return a}let p=D=>{let U=a.createAnalyser();return U.fftSize=512,D.connect(U),U},v=D=>{if(!D)return 0;let U=new Float32Array(D.fftSize);D.getFloatTimeDomainData(U);let I=0;for(let k of U)I+=k*k;return Math.min(1,Math.sqrt(I/U.length)*7)},A=D=>new Promise(U=>{if(D.iceGatheringState==="complete")return U();let I=setTimeout(U,2200);D.addEventListener("icegatheringstatechange",()=>D.iceGatheringState==="complete"&&(clearTimeout(I),U()))});class E{constructor(U){Object.assign(this,U,{mode:"connecting",pc:null,pid:null,sender:null,answer:null,remote:null,an:null,fails:0,nextT:0,rxLevel:0,rxAt:0,seen:[],dead:!1}),this.start()}start(){if(this.relayOnly){this.mode="relay",N();return}this.offerer?this.connect():this.wait=setTimeout(()=>!this.dead&&this.mode==="connecting"&&this.giveUp(),15e3)}drop(){clearTimeout(this.timer),this.pc&&(this.pc.onconnectionstatechange=this.pc.ontrack=null,this.pc.close()),this.pc=this.sender=null}end(){this.dead=!0,clearTimeout(this.retry),clearTimeout(this.wait),this.drop(),this.el?.remove(),this.node?.disconnect()}set(U){this.mode!==U&&(this.mode=U,N(),w())}fresh(U){this.drop(),this.pid=U;let I=this.pc=new RTCPeerConnection({iceServers:e});return I.ontrack=k=>{this.remote=k.streams[0]??new MediaStream([k.track]),this.el||(this.el=Object.assign(document.createElement("audio"),{autoplay:!0}),this.el.setAttribute("playsinline",""),x.append(this.el)),this.el.srcObject=this.remote,this.play(),this.watch()},I.onconnectionstatechange=()=>{if(this.pc!==I)return;let k=I.connectionState;k==="connected"?(clearTimeout(this.timer),this.fails=0,this.set("direct")):k==="failed"?this.giveUp():k==="disconnected"&&(clearTimeout(this.timer),this.timer=setTimeout(()=>this.pc===I&&I.connectionState!=="connected"&&this.giveUp(),4e3))},this.timer=setTimeout(()=>this.pc===I&&I.connectionState!=="connected"&&this.giveUp(),12e3),this.mode!=="relay"&&this.set("connecting"),I}giveUp(){this.drop(),!this.dead&&(this.fails++,this.set("relay"),this.offerer&&(clearTimeout(this.retry),this.retry=setTimeout(()=>!this.dead&&this.mode!=="direct"&&this.connect(),Math.min(15e3*this.fails,6e4))))}async connect(){let U=Math.random().toString(36).slice(2,9),I=this.fresh(U);try{let k=I.addTransceiver("audio",{direction:this.talks?"sendrecv":"sendonly"});if(this.sender=k.sender,c&&M(this)&&await this.sender.replaceTrack(c),await I.setLocalDescription(await I.createOffer()),await A(I),this.pc!==I)return;let V={k:"offer",id:U,sdp:I.localDescription.sdp};i(this.id,V);for(let K of[3e3,6500])setTimeout(()=>this.pc===I&&I.signalingState==="have-local-offer"&&i(this.id,V),K)}catch{this.pc===I&&this.giveUp()}}async signal(U){try{if(U.k==="offer"&&!this.offerer){if(this.pc&&U.id===this.pid){this.answer?.id===this.pid&&i(this.id,this.answer);return}let I=this.fresh(U.id);await I.setRemoteDescription({type:"offer",sdp:U.sdp}),this.said=t();let k=I.getTransceivers()[0];if(this.said?(k.direction="sendrecv",this.sender=k.sender,c&&M(this)&&await this.sender.replaceTrack(c)):k.direction="recvonly",await I.setLocalDescription(await I.createAnswer()),await A(I),this.pc!==I)return;this.answer={k:"answer",id:U.id,sdp:I.localDescription.sdp},i(this.id,this.answer)}else U.k==="again"&&this.offerer?performance.now()-(this.redo??-9e9)>1500&&(this.redo=performance.now(),clearTimeout(this.retry),this.connect()):U.k==="answer"&&this.offerer&&U.id===this.pid&&this.pc?.signalingState==="have-local-offer"&&await this.pc.setRemoteDescription({type:"answer",sdp:U.sdp})}catch{this.giveUp()}}play(){this.el?.play().then(()=>{S&&(S=!1,w())}).catch(U=>{U.name==="NotAllowedError"&&!S&&(S=!0,w())})}watch(){if(!a&&this.remote&&navigator.userActivation?.hasBeenActive)return void T();!a||!this.remote||(this.node?.disconnect(),this.node=a.createMediaStreamSource(this.remote),this.an=p(this.node))}hear(U){if(this.mode==="direct")return;let I=U[3];if(this.seen.includes(I))return;this.seen.push(I),this.seen.length>12&&this.seen.shift();let k=T();if(k.state!=="running"){S||(S=!0,w());return}let V=Dp(U),K=k.createBuffer(1,V.length,16e3);K.copyToChannel(V,0);let at=k.createBufferSource();at.buffer=K,at.connect(k.destination);let _t=k.currentTime;if(this.nextT<_t+.02&&(this.nextT=_t+.22),this.nextT>_t+1.2)return;at.start(this.nextT),this.nextT+=K.duration;let Nt=0;for(let j of V)Nt+=j*j;this.rxLevel=Math.min(1,Math.sqrt(Nt/V.length)*7),this.rxAt=performance.now()}get level(){return this.mode==="direct"?v(this.an):performance.now()-this.rxAt<260?this.rxLevel:0}}function R(D){let U=new Map(D.map(I=>[I.id,I]));for(let[I,k]of m){let V=U.get(I);!V||V.sn!==k.sn||V.offerer!==k.offerer||V.talks!==k.talks?(k.end(),m.delete(I),w()):(k.mate!==V.mate&&(k.mate=V.mate,C()),k.mine!==V.mine&&(k.mine=V.mine,!k.offerer&&k.answer&&k.said!==V.mine&&i(I,{k:"again"})))}for(let[I,k]of U)if(!m.has(I)){let V=new E(k);m.set(I,V);let K=g.get(I);g.delete(I),K&&!V.offerer&&performance.now()-K.at<12e3&&V.signal(K.m)}}async function O(D){if(D&&!c){if(!navigator.mediaDevices?.getUserMedia)throw Object.assign(new Error,{name:"Unsupported"});l=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:!0,noiseSuppression:!0,autoGainControl:!0}}),c=l.getAudioTracks()[0],c.onended=()=>{c=null,h=!1,u?.disconnect(),u=null;for(let U of m.values())U.sender?.replaceTrack(null).catch(()=>{});w()},T(),f=p(a.createMediaStreamSource(l)),C()}h=D,c&&(c.enabled=D),N(),w()}let H=()=>t()?[...m.values()].filter(D=>D.mode==="relay"&&M(D)).map(D=>D.id):[];async function N(){if(!(!(h&&c&&H().length)||u))try{T();let D=URL.createObjectURL(new Blob([Np],{type:"text/javascript"}));if(await a.audioWorklet.addModule(D),URL.revokeObjectURL(D),u||!l)return;u=new AudioWorkletNode(a,"tap",{numberOfOutputs:0}),a.createMediaStreamSource(l).connect(u),u.port.onmessage=U=>{let I=h?H():[];if(!I.length)return;let k=U.data,V=0;for(let K=0;K<k.length;K+=4)V+=k[K]*k[K];if(Math.sqrt(V/(k.length/4))>220&&(d=performance.now()),performance.now()-d<700){let K=Lp(k);K[3]=_=_+1&255,s(K,I,o)}}}catch{u=null}}return{setPeers:R,setMic:O,links:m,get scope(){return o},setScope(D){o!==D&&(o=D,C(),N(),w())},onSignal(D,U){let I=m.get(D);U.k==="offer"&&(!I||I.offerer)?g.set(D,{m:U,at:performance.now()}):I?.signal(U)},onRelay(D,U){m.get(D)?.hear(U)},get micOn(){return h},get blocked(){return S},mode(D){return m.get(D)?.mode},unlock(){T();let D=!1;for(let U of m.values())U.el&&(U.play(),D=!0),U.remote&&!U.an&&U.watch();!D&&S&&(S=!1,w())},level(D){return D===n?h?v(f):0:m.get(D)?.level??0},stats:D=>m.get(D)?.pc?.getStats()}}var Os=function(n,t){let s=n,r=Er[t],o=null,a=0,l=null,c=[],h={},f=function(p,v){a=s*4+17,o=(function(A){let E=new Array(A);for(let R=0;R<A;R+=1){E[R]=new Array(A);for(let O=0;O<A;O+=1)E[R][O]=null}return E})(a),u(0,0),u(a-7,0),u(0,a-7),S(),_(),g(p,v),s>=7&&m(p),l==null&&(l=M(s,r,c)),x(l,v)},u=function(p,v){for(let A=-1;A<=7;A+=1)if(!(p+A<=-1||a<=p+A))for(let E=-1;E<=7;E+=1)v+E<=-1||a<=v+E||(0<=A&&A<=6&&(E==0||E==6)||0<=E&&E<=6&&(A==0||A==6)||2<=A&&A<=4&&2<=E&&E<=4?o[p+A][v+E]=!0:o[p+A][v+E]=!1)},d=function(){let p=0,v=0;for(let A=0;A<8;A+=1){f(!0,A);let E=Bi.getLostPoint(h);(A==0||p>E)&&(p=E,v=A)}return v},_=function(){for(let p=8;p<a-8;p+=1)o[p][6]==null&&(o[p][6]=p%2==0);for(let p=8;p<a-8;p+=1)o[6][p]==null&&(o[6][p]=p%2==0)},S=function(){let p=Bi.getPatternPosition(s);for(let v=0;v<p.length;v+=1)for(let A=0;A<p.length;A+=1){let E=p[v],R=p[A];if(o[E][R]==null)for(let O=-2;O<=2;O+=1)for(let H=-2;H<=2;H+=1)O==-2||O==2||H==-2||H==2||O==0&&H==0?o[E+O][R+H]=!0:o[E+O][R+H]=!1}},m=function(p){let v=Bi.getBCHTypeNumber(s);for(let A=0;A<18;A+=1){let E=!p&&(v>>A&1)==1;o[Math.floor(A/3)][A%3+a-8-3]=E}for(let A=0;A<18;A+=1){let E=!p&&(v>>A&1)==1;o[A%3+a-8-3][Math.floor(A/3)]=E}},g=function(p,v){let A=r<<3|v,E=Bi.getBCHTypeInfo(A);for(let R=0;R<15;R+=1){let O=!p&&(E>>R&1)==1;R<6?o[R][8]=O:R<8?o[R+1][8]=O:o[a-15+R][8]=O}for(let R=0;R<15;R+=1){let O=!p&&(E>>R&1)==1;R<8?o[8][a-R-1]=O:R<9?o[8][15-R-1+1]=O:o[8][15-R-1]=O}o[a-8][8]=!p},x=function(p,v){let A=-1,E=a-1,R=7,O=0,H=Bi.getMaskFunction(v);for(let N=a-1;N>0;N-=2)for(N==6&&(N-=1);;){for(let D=0;D<2;D+=1)if(o[E][N-D]==null){let U=!1;O<p.length&&(U=(p[O]>>>R&1)==1),H(E,N-D)&&(U=!U),o[E][N-D]=U,R-=1,R==-1&&(O+=1,R=7)}if(E+=A,E<0||a<=E){E-=A,A=-A;break}}},w=function(p,v){let A=0,E=0,R=0,O=new Array(v.length),H=new Array(v.length);for(let I=0;I<v.length;I+=1){let k=v[I].dataCount,V=v[I].totalCount-k;E=Math.max(E,k),R=Math.max(R,V),O[I]=new Array(k);for(let Nt=0;Nt<O[I].length;Nt+=1)O[I][Nt]=255&p.getBuffer()[Nt+A];A+=k;let K=Bi.getErrorCorrectPolynomial(V),_t=Ar(O[I],K.getLength()-1).mod(K);H[I]=new Array(K.getLength()-1);for(let Nt=0;Nt<H[I].length;Nt+=1){let j=Nt+_t.getLength()-H[I].length;H[I][Nt]=j>=0?_t.getAt(j):0}}let N=0;for(let I=0;I<v.length;I+=1)N+=v[I].totalCount;let D=new Array(N),U=0;for(let I=0;I<E;I+=1)for(let k=0;k<v.length;k+=1)I<O[k].length&&(D[U]=O[k][I],U+=1);for(let I=0;I<R;I+=1)for(let k=0;k<v.length;k+=1)I<H[k].length&&(D[U]=H[k][I],U+=1);return D},M=function(p,v,A){let E=Bu.getRSBlocks(p,v),R=ku();for(let H=0;H<A.length;H+=1){let N=A[H];R.put(N.getMode(),4),R.put(N.getLength(),Bi.getLengthInBits(N.getMode(),p)),N.write(R)}let O=0;for(let H=0;H<E.length;H+=1)O+=E[H].dataCount;if(R.getLengthInBits()>O*8)throw"code length overflow. ("+R.getLengthInBits()+">"+O*8+")";for(R.getLengthInBits()+4<=O*8&&R.put(0,4);R.getLengthInBits()%8!=0;)R.putBit(!1);for(;!(R.getLengthInBits()>=O*8||(R.put(236,8),R.getLengthInBits()>=O*8));)R.put(17,8);return w(R,E)};h.addData=function(p,v){v=v||"Byte";let A=null;switch(v){case"Numeric":A=Up(p);break;case"Alphanumeric":A=Fp(p);break;case"Byte":A=Op(p);break;case"Kanji":A=Bp(p);break;default:throw"mode:"+v}c.push(A),l=null},h.isDark=function(p,v){if(p<0||a<=p||v<0||a<=v)throw p+","+v;return o[p][v]},h.getModuleCount=function(){return a},h.make=function(){if(s<1){let p=1;for(;p<40;p++){let v=Bu.getRSBlocks(p,r),A=ku();for(let R=0;R<c.length;R++){let O=c[R];A.put(O.getMode(),4),A.put(O.getLength(),Bi.getLengthInBits(O.getMode(),p)),O.write(A)}let E=0;for(let R=0;R<v.length;R++)E+=v[R].dataCount;if(A.getLengthInBits()<=E*8)break}s=p}f(!1,d())},h.createTableTag=function(p,v){p=p||2,v=typeof v>"u"?p*4:v;let A="";A+='<table style="',A+=" border-width: 0px; border-style: none;",A+=" border-collapse: collapse;",A+=" padding: 0px; margin: "+v+"px;",A+='">',A+="<tbody>";for(let E=0;E<h.getModuleCount();E+=1){A+="<tr>";for(let R=0;R<h.getModuleCount();R+=1)A+='<td style="',A+=" border-width: 0px; border-style: none;",A+=" border-collapse: collapse;",A+=" padding: 0px; margin: 0px;",A+=" width: "+p+"px;",A+=" height: "+p+"px;",A+=" background-color: ",A+=h.isDark(E,R)?"#000000":"#ffffff",A+=";",A+='"/>';A+="</tr>"}return A+="</tbody>",A+="</table>",A},h.createSvgTag=function(p,v,A,E){let R={};typeof arguments[0]=="object"&&(R=arguments[0],p=R.cellSize,v=R.margin,A=R.alt,E=R.title),p=p||2,v=typeof v>"u"?p*4:v,A=typeof A=="string"?{text:A}:A||{},A.text=A.text||null,A.id=A.text?A.id||"qrcode-description":null,E=typeof E=="string"?{text:E}:E||{},E.text=E.text||null,E.id=E.text?E.id||"qrcode-title":null;let O=h.getModuleCount()*p+v*2,H,N,D,U,I="",k;for(k="l"+p+",0 0,"+p+" -"+p+",0 0,-"+p+"z ",I+='<svg version="1.1" xmlns="http://www.w3.org/2000/svg"',I+=R.scalable?"":' width="'+O+'px" height="'+O+'px"',I+=' viewBox="0 0 '+O+" "+O+'" ',I+=' preserveAspectRatio="xMinYMin meet"',I+=E.text||A.text?' role="img" aria-labelledby="'+C([E.id,A.id].join(" ").trim())+'"':"",I+=">",I+=E.text?'<title id="'+C(E.id)+'">'+C(E.text)+"</title>":"",I+=A.text?'<description id="'+C(A.id)+'">'+C(A.text)+"</description>":"",I+='<rect width="100%" height="100%" fill="white" cx="0" cy="0"/>',I+='<path d="',D=0;D<h.getModuleCount();D+=1)for(U=D*p+v,H=0;H<h.getModuleCount();H+=1)h.isDark(D,H)&&(N=H*p+v,I+="M"+N+","+U+k);return I+='" stroke="transparent" fill="black"/>',I+="</svg>",I},h.createDataURL=function(p,v){p=p||2,v=typeof v>"u"?p*4:v;let A=h.getModuleCount()*p+v*2,E=v,R=A-v;return Gp(A,A,function(O,H){if(E<=O&&O<R&&E<=H&&H<R){let N=Math.floor((O-E)/p),D=Math.floor((H-E)/p);return h.isDark(D,N)?0:1}else return 1})},h.createImgTag=function(p,v,A){p=p||2,v=typeof v>"u"?p*4:v;let E=h.getModuleCount()*p+v*2,R="";return R+="<img",R+=' src="',R+=h.createDataURL(p,v),R+='"',R+=' width="',R+=E,R+='"',R+=' height="',R+=E,R+='"',A&&(R+=' alt="',R+=C(A),R+='"'),R+="/>",R};let C=function(p){let v="";for(let A=0;A<p.length;A+=1){let E=p.charAt(A);switch(E){case"<":v+="&lt;";break;case">":v+="&gt;";break;case"&":v+="&amp;";break;case'"':v+="&quot;";break;default:v+=E;break}}return v},T=function(p){p=typeof p>"u"?2:p;let A=h.getModuleCount()*1+p*2,E=p,R=A-p,O,H,N,D,U,I={"\u2588\u2588":"\u2588","\u2588 ":"\u2580"," \u2588":"\u2584","  ":" "},k={"\u2588\u2588":"\u2580","\u2588 ":"\u2580"," \u2588":" ","  ":" "},V="";for(O=0;O<A;O+=2){for(N=Math.floor((O-E)/1),D=Math.floor((O+1-E)/1),H=0;H<A;H+=1)U="\u2588",E<=H&&H<R&&E<=O&&O<R&&h.isDark(N,Math.floor((H-E)/1))&&(U=" "),E<=H&&H<R&&E<=O+1&&O+1<R&&h.isDark(D,Math.floor((H-E)/1))?U+=" ":U+="\u2588",V+=p<1&&O+1>=R?k[U]:I[U];V+=`
`}return A%2&&p>0?V.substring(0,V.length-A-1)+Array(A+1).join("\u2580"):V.substring(0,V.length-1)};return h.createASCII=function(p,v){if(p=p||1,p<2)return T(v);p-=1,v=typeof v>"u"?p*2:v;let A=h.getModuleCount()*p+v*2,E=v,R=A-v,O,H,N,D,U=Array(p+1).join("\u2588\u2588"),I=Array(p+1).join("  "),k="",V="";for(O=0;O<A;O+=1){for(N=Math.floor((O-E)/p),V="",H=0;H<A;H+=1)D=1,E<=H&&H<R&&E<=O&&O<R&&h.isDark(N,Math.floor((H-E)/p))&&(D=0),V+=D?U:I;for(N=0;N<p;N+=1)k+=V+`
`}return k.substring(0,k.length-1)},h.renderTo2dContext=function(p,v){v=v||2;let A=h.getModuleCount();for(let E=0;E<A;E++)for(let R=0;R<A;R++)p.fillStyle=h.isDark(E,R)?"black":"white",p.fillRect(R*v,E*v,v,v)},h};Os.stringToBytes=function(n){let t=[];for(let e=0;e<n.length;e+=1){let i=n.charCodeAt(e);t.push(i&255)}return t};Os.createStringToBytes=function(n,t){let e=(function(){let s=zp(n),r=function(){let l=s.read();if(l==-1)throw"eof";return l},o=0,a={};for(;;){let l=s.read();if(l==-1)break;let c=r(),h=r(),f=r(),u=String.fromCharCode(l<<8|c),d=h<<8|f;a[u]=d,o+=1}if(o!=t)throw o+" != "+t;return a})(),i=63;return function(s){let r=[];for(let o=0;o<s.length;o+=1){let a=s.charCodeAt(o);if(a<128)r.push(a);else{let l=e[s.charAt(o)];typeof l=="number"?(l&255)==l?r.push(l):(r.push(l>>>8),r.push(l&255)):r.push(i)}}return r}};var un={MODE_NUMBER:1,MODE_ALPHA_NUM:2,MODE_8BIT_BYTE:4,MODE_KANJI:8},Er={L:1,M:0,Q:3,H:2},Oi={PATTERN000:0,PATTERN001:1,PATTERN010:2,PATTERN011:3,PATTERN100:4,PATTERN101:5,PATTERN110:6,PATTERN111:7},Bi=(function(){let n=[[],[6,18],[6,22],[6,26],[6,30],[6,34],[6,22,38],[6,24,42],[6,26,46],[6,28,50],[6,30,54],[6,32,58],[6,34,62],[6,26,46,66],[6,26,48,70],[6,26,50,74],[6,30,54,78],[6,30,56,82],[6,30,58,86],[6,34,62,90],[6,28,50,72,94],[6,26,50,74,98],[6,30,54,78,102],[6,28,54,80,106],[6,32,58,84,110],[6,30,58,86,114],[6,34,62,90,118],[6,26,50,74,98,122],[6,30,54,78,102,126],[6,26,52,78,104,130],[6,30,56,82,108,134],[6,34,60,86,112,138],[6,30,58,86,114,142],[6,34,62,90,118,146],[6,30,54,78,102,126,150],[6,24,50,76,102,128,154],[6,28,54,80,106,132,158],[6,32,58,84,110,136,162],[6,26,54,82,110,138,166],[6,30,58,86,114,142,170]],t=1335,e=7973,i=21522,s={},r=function(o){let a=0;for(;o!=0;)a+=1,o>>>=1;return a};return s.getBCHTypeInfo=function(o){let a=o<<10;for(;r(a)-r(t)>=0;)a^=t<<r(a)-r(t);return(o<<10|a)^i},s.getBCHTypeNumber=function(o){let a=o<<12;for(;r(a)-r(e)>=0;)a^=e<<r(a)-r(e);return o<<12|a},s.getPatternPosition=function(o){return n[o-1]},s.getMaskFunction=function(o){switch(o){case Oi.PATTERN000:return function(a,l){return(a+l)%2==0};case Oi.PATTERN001:return function(a,l){return a%2==0};case Oi.PATTERN010:return function(a,l){return l%3==0};case Oi.PATTERN011:return function(a,l){return(a+l)%3==0};case Oi.PATTERN100:return function(a,l){return(Math.floor(a/2)+Math.floor(l/3))%2==0};case Oi.PATTERN101:return function(a,l){return a*l%2+a*l%3==0};case Oi.PATTERN110:return function(a,l){return(a*l%2+a*l%3)%2==0};case Oi.PATTERN111:return function(a,l){return(a*l%3+(a+l)%2)%2==0};default:throw"bad maskPattern:"+o}},s.getErrorCorrectPolynomial=function(o){let a=Ar([1],0);for(let l=0;l<o;l+=1)a=a.multiply(Ar([1,ki.gexp(l)],0));return a},s.getLengthInBits=function(o,a){if(1<=a&&a<10)switch(o){case un.MODE_NUMBER:return 10;case un.MODE_ALPHA_NUM:return 9;case un.MODE_8BIT_BYTE:return 8;case un.MODE_KANJI:return 8;default:throw"mode:"+o}else if(a<27)switch(o){case un.MODE_NUMBER:return 12;case un.MODE_ALPHA_NUM:return 11;case un.MODE_8BIT_BYTE:return 16;case un.MODE_KANJI:return 10;default:throw"mode:"+o}else if(a<41)switch(o){case un.MODE_NUMBER:return 14;case un.MODE_ALPHA_NUM:return 13;case un.MODE_8BIT_BYTE:return 16;case un.MODE_KANJI:return 12;default:throw"mode:"+o}else throw"type:"+a},s.getLostPoint=function(o){let a=o.getModuleCount(),l=0;for(let f=0;f<a;f+=1)for(let u=0;u<a;u+=1){let d=0,_=o.isDark(f,u);for(let S=-1;S<=1;S+=1)if(!(f+S<0||a<=f+S))for(let m=-1;m<=1;m+=1)u+m<0||a<=u+m||S==0&&m==0||_==o.isDark(f+S,u+m)&&(d+=1);d>5&&(l+=3+d-5)}for(let f=0;f<a-1;f+=1)for(let u=0;u<a-1;u+=1){let d=0;o.isDark(f,u)&&(d+=1),o.isDark(f+1,u)&&(d+=1),o.isDark(f,u+1)&&(d+=1),o.isDark(f+1,u+1)&&(d+=1),(d==0||d==4)&&(l+=3)}for(let f=0;f<a;f+=1)for(let u=0;u<a-6;u+=1)o.isDark(f,u)&&!o.isDark(f,u+1)&&o.isDark(f,u+2)&&o.isDark(f,u+3)&&o.isDark(f,u+4)&&!o.isDark(f,u+5)&&o.isDark(f,u+6)&&(l+=40);for(let f=0;f<a;f+=1)for(let u=0;u<a-6;u+=1)o.isDark(u,f)&&!o.isDark(u+1,f)&&o.isDark(u+2,f)&&o.isDark(u+3,f)&&o.isDark(u+4,f)&&!o.isDark(u+5,f)&&o.isDark(u+6,f)&&(l+=40);let c=0;for(let f=0;f<a;f+=1)for(let u=0;u<a;u+=1)o.isDark(u,f)&&(c+=1);let h=Math.abs(100*c/a/a-50)/5;return l+=h*10,l},s})(),ki=(function(){let n=new Array(256),t=new Array(256);for(let i=0;i<8;i+=1)n[i]=1<<i;for(let i=8;i<256;i+=1)n[i]=n[i-4]^n[i-5]^n[i-6]^n[i-8];for(let i=0;i<255;i+=1)t[n[i]]=i;let e={};return e.glog=function(i){if(i<1)throw"glog("+i+")";return t[i]},e.gexp=function(i){for(;i<0;)i+=255;for(;i>=256;)i-=255;return n[i]},e})(),Ar=function(n,t){if(typeof n.length>"u")throw n.length+"/"+t;let e=(function(){let s=0;for(;s<n.length&&n[s]==0;)s+=1;let r=new Array(n.length-s+t);for(let o=0;o<n.length-s;o+=1)r[o]=n[o+s];return r})(),i={};return i.getAt=function(s){return e[s]},i.getLength=function(){return e.length},i.multiply=function(s){let r=new Array(i.getLength()+s.getLength()-1);for(let o=0;o<i.getLength();o+=1)for(let a=0;a<s.getLength();a+=1)r[o+a]^=ki.gexp(ki.glog(i.getAt(o))+ki.glog(s.getAt(a)));return Ar(r,0)},i.mod=function(s){if(i.getLength()-s.getLength()<0)return i;let r=ki.glog(i.getAt(0))-ki.glog(s.getAt(0)),o=new Array(i.getLength());for(let a=0;a<i.getLength();a+=1)o[a]=i.getAt(a);for(let a=0;a<s.getLength();a+=1)o[a]^=ki.gexp(ki.glog(s.getAt(a))+r);return Ar(o,0).mod(s)},i},Bu=(function(){let n=[[1,26,19],[1,26,16],[1,26,13],[1,26,9],[1,44,34],[1,44,28],[1,44,22],[1,44,16],[1,70,55],[1,70,44],[2,35,17],[2,35,13],[1,100,80],[2,50,32],[2,50,24],[4,25,9],[1,134,108],[2,67,43],[2,33,15,2,34,16],[2,33,11,2,34,12],[2,86,68],[4,43,27],[4,43,19],[4,43,15],[2,98,78],[4,49,31],[2,32,14,4,33,15],[4,39,13,1,40,14],[2,121,97],[2,60,38,2,61,39],[4,40,18,2,41,19],[4,40,14,2,41,15],[2,146,116],[3,58,36,2,59,37],[4,36,16,4,37,17],[4,36,12,4,37,13],[2,86,68,2,87,69],[4,69,43,1,70,44],[6,43,19,2,44,20],[6,43,15,2,44,16],[4,101,81],[1,80,50,4,81,51],[4,50,22,4,51,23],[3,36,12,8,37,13],[2,116,92,2,117,93],[6,58,36,2,59,37],[4,46,20,6,47,21],[7,42,14,4,43,15],[4,133,107],[8,59,37,1,60,38],[8,44,20,4,45,21],[12,33,11,4,34,12],[3,145,115,1,146,116],[4,64,40,5,65,41],[11,36,16,5,37,17],[11,36,12,5,37,13],[5,109,87,1,110,88],[5,65,41,5,66,42],[5,54,24,7,55,25],[11,36,12,7,37,13],[5,122,98,1,123,99],[7,73,45,3,74,46],[15,43,19,2,44,20],[3,45,15,13,46,16],[1,135,107,5,136,108],[10,74,46,1,75,47],[1,50,22,15,51,23],[2,42,14,17,43,15],[5,150,120,1,151,121],[9,69,43,4,70,44],[17,50,22,1,51,23],[2,42,14,19,43,15],[3,141,113,4,142,114],[3,70,44,11,71,45],[17,47,21,4,48,22],[9,39,13,16,40,14],[3,135,107,5,136,108],[3,67,41,13,68,42],[15,54,24,5,55,25],[15,43,15,10,44,16],[4,144,116,4,145,117],[17,68,42],[17,50,22,6,51,23],[19,46,16,6,47,17],[2,139,111,7,140,112],[17,74,46],[7,54,24,16,55,25],[34,37,13],[4,151,121,5,152,122],[4,75,47,14,76,48],[11,54,24,14,55,25],[16,45,15,14,46,16],[6,147,117,4,148,118],[6,73,45,14,74,46],[11,54,24,16,55,25],[30,46,16,2,47,17],[8,132,106,4,133,107],[8,75,47,13,76,48],[7,54,24,22,55,25],[22,45,15,13,46,16],[10,142,114,2,143,115],[19,74,46,4,75,47],[28,50,22,6,51,23],[33,46,16,4,47,17],[8,152,122,4,153,123],[22,73,45,3,74,46],[8,53,23,26,54,24],[12,45,15,28,46,16],[3,147,117,10,148,118],[3,73,45,23,74,46],[4,54,24,31,55,25],[11,45,15,31,46,16],[7,146,116,7,147,117],[21,73,45,7,74,46],[1,53,23,37,54,24],[19,45,15,26,46,16],[5,145,115,10,146,116],[19,75,47,10,76,48],[15,54,24,25,55,25],[23,45,15,25,46,16],[13,145,115,3,146,116],[2,74,46,29,75,47],[42,54,24,1,55,25],[23,45,15,28,46,16],[17,145,115],[10,74,46,23,75,47],[10,54,24,35,55,25],[19,45,15,35,46,16],[17,145,115,1,146,116],[14,74,46,21,75,47],[29,54,24,19,55,25],[11,45,15,46,46,16],[13,145,115,6,146,116],[14,74,46,23,75,47],[44,54,24,7,55,25],[59,46,16,1,47,17],[12,151,121,7,152,122],[12,75,47,26,76,48],[39,54,24,14,55,25],[22,45,15,41,46,16],[6,151,121,14,152,122],[6,75,47,34,76,48],[46,54,24,10,55,25],[2,45,15,64,46,16],[17,152,122,4,153,123],[29,74,46,14,75,47],[49,54,24,10,55,25],[24,45,15,46,46,16],[4,152,122,18,153,123],[13,74,46,32,75,47],[48,54,24,14,55,25],[42,45,15,32,46,16],[20,147,117,4,148,118],[40,75,47,7,76,48],[43,54,24,22,55,25],[10,45,15,67,46,16],[19,148,118,6,149,119],[18,75,47,31,76,48],[34,54,24,34,55,25],[20,45,15,61,46,16]],t=function(s,r){let o={};return o.totalCount=s,o.dataCount=r,o},e={},i=function(s,r){switch(r){case Er.L:return n[(s-1)*4+0];case Er.M:return n[(s-1)*4+1];case Er.Q:return n[(s-1)*4+2];case Er.H:return n[(s-1)*4+3];default:return}};return e.getRSBlocks=function(s,r){let o=i(s,r);if(typeof o>"u")throw"bad rs block @ typeNumber:"+s+"/errorCorrectionLevel:"+r;let a=o.length/3,l=[];for(let c=0;c<a;c+=1){let h=o[c*3+0],f=o[c*3+1],u=o[c*3+2];for(let d=0;d<h;d+=1)l.push(t(f,u))}return l},e})(),ku=function(){let n=[],t=0,e={};return e.getBuffer=function(){return n},e.getAt=function(i){let s=Math.floor(i/8);return(n[s]>>>7-i%8&1)==1},e.put=function(i,s){for(let r=0;r<s;r+=1)e.putBit((i>>>s-r-1&1)==1)},e.getLengthInBits=function(){return t},e.putBit=function(i){let s=Math.floor(t/8);n.length<=s&&n.push(0),i&&(n[s]|=128>>>t%8),t+=1},e},Up=function(n){let t=un.MODE_NUMBER,e=n,i={};i.getMode=function(){return t},i.getLength=function(o){return e.length},i.write=function(o){let a=e,l=0;for(;l+2<a.length;)o.put(s(a.substring(l,l+3)),10),l+=3;l<a.length&&(a.length-l==1?o.put(s(a.substring(l,l+1)),4):a.length-l==2&&o.put(s(a.substring(l,l+2)),7))};let s=function(o){let a=0;for(let l=0;l<o.length;l+=1)a=a*10+r(o.charAt(l));return a},r=function(o){if("0"<=o&&o<="9")return o.charCodeAt(0)-48;throw"illegal char :"+o};return i},Fp=function(n){let t=un.MODE_ALPHA_NUM,e=n,i={};i.getMode=function(){return t},i.getLength=function(r){return e.length},i.write=function(r){let o=e,a=0;for(;a+1<o.length;)r.put(s(o.charAt(a))*45+s(o.charAt(a+1)),11),a+=2;a<o.length&&r.put(s(o.charAt(a)),6)};let s=function(r){if("0"<=r&&r<="9")return r.charCodeAt(0)-48;if("A"<=r&&r<="Z")return r.charCodeAt(0)-65+10;switch(r){case" ":return 36;case"$":return 37;case"%":return 38;case"*":return 39;case"+":return 40;case"-":return 41;case".":return 42;case"/":return 43;case":":return 44;default:throw"illegal char :"+r}};return i},Op=function(n){let t=un.MODE_8BIT_BYTE,e=n,i=Os.stringToBytes(n),s={};return s.getMode=function(){return t},s.getLength=function(r){return i.length},s.write=function(r){for(let o=0;o<i.length;o+=1)r.put(i[o],8)},s},Bp=function(n){let t=un.MODE_KANJI,e=n,i=Os.stringToBytes;(function(o,a){let l=i(o);if(l.length!=2||(l[0]<<8|l[1])!=a)throw"sjis not supported."})("\u53CB",38726);let s=i(n),r={};return r.getMode=function(){return t},r.getLength=function(o){return~~(s.length/2)},r.write=function(o){let a=s,l=0;for(;l+1<a.length;){let c=(255&a[l])<<8|255&a[l+1];if(33088<=c&&c<=40956)c-=33088;else if(57408<=c&&c<=60351)c-=49472;else throw"illegal char at "+(l+1)+"/"+c;c=(c>>>8&255)*192+(c&255),o.put(c,13),l+=2}if(l<a.length)throw"illegal char at "+(l+1)},r},zu=function(){let n=[],t={};return t.writeByte=function(e){n.push(e&255)},t.writeShort=function(e){t.writeByte(e),t.writeByte(e>>>8)},t.writeBytes=function(e,i,s){i=i||0,s=s||e.length;for(let r=0;r<s;r+=1)t.writeByte(e[r+i])},t.writeString=function(e){for(let i=0;i<e.length;i+=1)t.writeByte(e.charCodeAt(i))},t.toByteArray=function(){return n},t.toString=function(){let e="";e+="[";for(let i=0;i<n.length;i+=1)i>0&&(e+=","),e+=n[i];return e+="]",e},t},kp=function(){let n=0,t=0,e=0,i="",s={},r=function(a){i+=String.fromCharCode(o(a&63))},o=function(a){if(a<0)throw"n:"+a;if(a<26)return 65+a;if(a<52)return 97+(a-26);if(a<62)return 48+(a-52);if(a==62)return 43;if(a==63)return 47;throw"n:"+a};return s.writeByte=function(a){for(n=n<<8|a&255,t+=8,e+=1;t>=6;)r(n>>>t-6),t-=6},s.flush=function(){if(t>0&&(r(n<<6-t),n=0,t=0),e%3!=0){let a=3-e%3;for(let l=0;l<a;l+=1)i+="="}},s.toString=function(){return i},s},zp=function(n){let t=n,e=0,i=0,s=0,r={};r.read=function(){for(;s<8;){if(e>=t.length){if(s==0)return-1;throw"unexpected end of file./"+s}let l=t.charAt(e);if(e+=1,l=="=")return s=0,-1;if(l.match(/^\s$/))continue;i=i<<6|o(l.charCodeAt(0)),s+=6}let a=i>>>s-8&255;return s-=8,a};let o=function(a){if(65<=a&&a<=90)return a-65;if(97<=a&&a<=122)return a-97+26;if(48<=a&&a<=57)return a-48+52;if(a==43)return 62;if(a==47)return 63;throw"c:"+a};return r},Hp=function(n,t){let e=n,i=t,s=new Array(n*t),r={};r.setPixel=function(c,h,f){s[h*e+c]=f},r.write=function(c){c.writeString("GIF87a"),c.writeShort(e),c.writeShort(i),c.writeByte(128),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(255),c.writeByte(255),c.writeByte(255),c.writeString(","),c.writeShort(0),c.writeShort(0),c.writeShort(e),c.writeShort(i),c.writeByte(0);let h=2,f=a(h);c.writeByte(h);let u=0;for(;f.length-u>255;)c.writeByte(255),c.writeBytes(f,u,255),u+=255;c.writeByte(f.length-u),c.writeBytes(f,u,f.length-u),c.writeByte(0),c.writeString(";")};let o=function(c){let h=c,f=0,u=0,d={};return d.write=function(_,S){if(_>>>S)throw"length over";for(;f+S>=8;)h.writeByte(255&(_<<f|u)),S-=8-f,_>>>=8-f,u=0,f=0;u=_<<f|u,f=f+S},d.flush=function(){f>0&&h.writeByte(u)},d},a=function(c){let h=1<<c,f=(1<<c)+1,u=c+1,d=l();for(let x=0;x<h;x+=1)d.add(String.fromCharCode(x));d.add(String.fromCharCode(h)),d.add(String.fromCharCode(f));let _=zu(),S=o(_);S.write(h,u);let m=0,g=String.fromCharCode(s[m]);for(m+=1;m<s.length;){let x=String.fromCharCode(s[m]);m+=1,d.contains(g+x)?g=g+x:(S.write(d.indexOf(g),u),d.size()<4095&&(d.size()==1<<u&&(u+=1),d.add(g+x)),g=x)}return S.write(d.indexOf(g),u),S.write(f,u),S.flush(),_.toByteArray()},l=function(){let c={},h=0,f={};return f.add=function(u){if(f.contains(u))throw"dup key:"+u;c[u]=h,h+=1},f.size=function(){return h},f.indexOf=function(u){return c[u]},f.contains=function(u){return typeof c[u]<"u"},f};return r},Gp=function(n,t,e){let i=Hp(n,t);for(let a=0;a<t;a+=1)for(let l=0;l<n;l+=1)i.setPixel(l,a,e(l,a));let s=zu();i.write(s);let r=kp(),o=s.toByteArray();for(let a=0;a<o.length;a+=1)r.writeByte(o[a]);return r.flush(),"data:image/gif;base64,"+r},Hu=Os,Ev=Os.stringToBytes;var Yt=n=>document.querySelector(n),xi=n=>String(n).replace(/[&<>"']/g,t=>`&#${t.charCodeAt(0)};`),fn=n=>String(n).replace(/\d/g,t=>"\u0660\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669"[t]),jo=n=>String(n??"").replace(/[\u0000-\u001f‪-‮⁦-⁩<>]/g,"").replace(/\s+/g," ").trim().slice(0,14),Ee=(n,t,e="")=>`<button id="${n}" class="${e}">${t}</button>`,Cr=(n,t,e,i)=>`<fieldset class="pickone"><legend>${t}</legend><div class="seg" style="--n:${e.length}">${e.map(([s,r])=>`<button role="radio" aria-checked="${i===s}" data-set="${n}" data-v="${s}">${r}</button>`).join("")}</div></fieldset>`,si=(n,t)=>{let e=Yt(n);e&&e.textContent!==t&&(e.textContent=t)},ds=(n,t)=>{let e=Yt(n);e&&e._h!==t&&(e._h=t,e.innerHTML=t)},Rr={get(n){try{return localStorage.getItem(n)}catch{return null}},set(n,t){try{localStorage.setItem(n,t)}catch{}}},Dc=n=>{try{return JSON.parse(n)}catch{return null}},tn={get:n=>Dc(Rr.get("bil:"+n)),set(n,t){Rr.set("bil:"+n,JSON.stringify(t))},del(n){try{localStorage.removeItem("bil:"+n)}catch{}}},Vp=()=>{for(let n of["store:nm","shz:nm"]){let t=Rr.get(n);if(t){let e=Dc(t);return jo(typeof e=="string"?e:e===null?t:"")}}return""},Qo={get(n){try{return sessionStorage.getItem("bil:"+n)}catch{return null}},set(n,t){try{sessionStorage.setItem("bil:"+n,t)}catch{}}},Lc=6048e5,Wp=6,Xp=8,qp="https://asam42916-lgtm.github.io/store/games.json",Yp=(document.currentScript?.src.match(/v=(\w+)/)??[])[1];function Gu(n){let t={...Nu,...window.GAME_CFG||{}},e=n.sfx,i=document.title,s={S:null,cfg:t,room:null,me:null,kind:"p",want:null,entered:!1,myName:Vp(),opt:{...n.defaults,...tn.get("opt")},links:0,voice:null,net:null,peers:new Map,sheet:null,backTo:null,bornAt:1/0,booted:!1,sn:fs(6)};s.S=n.fresh();let{peers:r}=s,o=()=>n.seats(s.S),a=P=>o().find(X=>s.S.seats[X]?.id===P)??null,l=()=>s.me&&a(s.me),c=P=>{if(P===s.me)return!0;let X=r.get(P);return!!X&&performance.now()-X.at<17e3},h=P=>!!s.S.seats[P]&&c(s.S.seats[P].id),f=()=>s.S.h&&c(s.S.h)&&a(s.S.h)?s.S.h:s.S.seats[o().find(h)]?.id??null,u=()=>s.entered&&!!s.me&&f()===s.me&&(s.S.h===s.me||performance.now()-s.bornAt>12e3),d=new Map,_=P=>c(P)?(d.delete(P),0):(d.has(P)||d.set(P,performance.now()),performance.now()-d.get(P)),S=()=>o().every(P=>s.S.seats[P]),m=()=>[...r].filter(([P,X])=>X.in&&c(P)&&!a(P)).map(([P])=>P).sort(),g=P=>s.S.seats[P]?.nm||(P===l()?"\u0623\u0646\u062A":n.nameFor(P)),x=P=>{let X=a(P);return X?g(X):r.get(P)?.nm||"\u0636\u064A\u0641"},w=P=>!s.S.seats[P]||s.S.seats[P].id!==s.me&&_(s.S.seats[P].id)>25e3,M=()=>location.origin+location.pathname,C=()=>M()+"#"+s.room,T=()=>M()+"#g-"+s.room,p=()=>s.kind==="p"&&!l()&&!v(s.me),v=P=>s.S.pm.mute.includes(P),A=P=>!v(P)&&(!!a(P)||s.S.pm.open&&s.S.pm.ok.includes(P));function E(P){u()&&(s.S={...s.S,pm:{...s.S.pm,...P,v:s.S.pm.v+1}},N(!0),_t(!0))}function R(){if(!u()||!s.S.pm.open)return;let P=m(),X=Math.max(0,Xp-o().filter(mt=>s.S.seats[mt]&&!n.isBot?.(mt)).length),J=[...s.S.pm.ok.filter(mt=>P.includes(mt)&&!v(mt)),...P.filter(mt=>!s.S.pm.ok.includes(mt)&&!v(mt))].slice(0,X);J.join()!==s.S.pm.ok.join()&&E({ok:J})}let O=(P,X)=>E({mute:X?[...new Set([...s.S.pm.mute,P])].slice(-60):s.S.pm.mute.filter(J=>J!==P)});function H(){if(!s.room)return;let P=tn.get("room:"+s.room)??{},X=(P.ids??[]).filter(J=>J.id!==s.me);X.push({id:s.me,kind:s.kind,in:s.entered}),tn.set("room:"+s.room,{ids:X.slice(-6),S:s.S,X:n.keep?.(),t:Date.now()})}function N(P){let X=!s.booted;s.booted=!0,n.onState({local:P,boot:X}),H(),P&&U(),["end","join","invite","people"].includes(s.sheet)&&ct(s.sheet,!0),Ot(),pt()}let D=0,U=()=>{s.net&&l()&&(D=performance.now(),s.net.send("s",s.S,l(),!0))};function I(P){s.S=P,N(!0)}function k(P,X){s.S={...s.S,seats:{...s.S.seats,...P},sv:s.S.sv+1},s.S.on=s.S.on||!!X||!n.manualStart&&S(),N(!0)}function V(P,X){if(!u()||X.k!=="p"||!X.in)return;let J=a(P),mt=jo(X.nm);if(J){s.S.seats[J].nm!==mt&&k({[J]:{id:P,nm:mt}});return}let Qt=o().filter(Xe=>!s.S.seats[Xe]),re=o().filter(Xe=>s.S.seats[Xe]&&s.S.seats[Xe].id!==s.me&&_(s.S.seats[Xe].id)>25e3),Oe=Qt.includes(X.want)||re.includes(X.want)?X.want:Qt[0]??re[0];Oe&&k({[Oe]:{id:P,nm:mt}})}function K(P){l()||!w(P)||(s.kind="p",s.want=P,H(),F("\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026"),_t(!0),pt())}let at=0;function _t(P){let X=performance.now();!s.net||!P&&X-at<900||(at=X,s.net.send("p",{k:s.kind,in:s.entered,nm:s.myName,want:s.want,sn:s.sn,mic:!!s.voice?.micOn,sc:s.voice?.scope,v:n.stamp(s.S),br:s.net.brokers,pm:u()?s.S.pm:void 0,...n.hiExtra?.()},"p"))}function Nt(P,X,J){if(P==="s"){let Oe=n.stamp(s.S),Xe=n.merge(s.S,X);(n.stamp(Xe)!==Oe||JSON.stringify(Xe)!==JSON.stringify(s.S))&&(s.S=Xe,N(!1));return}if(P==="x"){X.to===s.me&&(X.k==="app"?n.onMsg?.("x",X,J):Et().onSignal(J,X));return}if(P!=="p")return n.onMsg?.(P,X,J);if(X.bye)return r.delete(J),j();let mt=c(J),Qt={k:X.k==="v"?"v":"p",in:!!X.in,nm:jo(X.nm),want:X.want,mic:!!X.mic,sn:X.sn,br:Array.isArray(X.br)?X.br:[],sc:X.sc==="team"?"team":"all",at:performance.now()},re=s.entered&&Qt.in&&!r.get(J)?.in&&Qt.k==="v";if(X.pm){let Oe=n.newerPerm(s.S.pm,X.pm);Oe!==s.S.pm&&Oe.v!==s.S.pm.v&&(s.S={...s.S,pm:Oe},N(!1))}n.onHi?.(X,J),r.set(J,Qt),d.delete(J),V(J,Qt),R(),mt||_t(!0),re&&l()&&F((Qt.nm||"\u0636\u064A\u0641")+" \u062D\u0636\u0631"),X.v!==n.stamp(s.S)&&l()&&performance.now()-D>700&&U(),j()}function j(){Ot(),pt(),["join","guest","invite","people"].includes(s.sheet)&&ct(s.sheet,!0)}let wt=!1,It=()=>!!n.twoTeams?.(),Vt=P=>{let X=a(P),J=l();return!!X&&!!J&&X!==J&&X[0]===J[0]};function Et(){return s.voice??(s.voice=Ou({me:s.me,canTalk:()=>A(s.me),ice:t.ice,send:(P,X)=>s.net.send("x",{...X,to:P},"x"),relay:(P,X,J)=>s.net.audio(P,X.map(mt=>r.get(mt)?.br??[]),J==="team"?s.me+"/t":s.me),onChange:()=>{pt(),_t(!0)}})),!wt&&It()&&l()&&s.voice.setScope("team"),window.__voice=s.voice,s.voice}function Ot(){if(!s.entered||!s.net)return;let P=A(s.me),X=[...m(),...l()?[]:[s.me]].sort(),J=Qt=>X.indexOf(Qt)>=Wp,mt=[];for(let[Qt,re]of r){if(!re.in||!c(Qt))continue;let Oe=A(Qt);!P&&!Oe||mt.push({id:Qt,sn:re.sn,offerer:P&&(!Oe||s.me<Qt),talks:Oe,mine:P,mate:It()&&Vt(Qt),relayOnly:J(Qt)||J(s.me)})}Et(),wt||s.voice.setScope(It()&&l()?"team":"all"),s.voice.setPeers(mt),!P&&!p()&&s.voice.micOn&&(s.voice.setMic(!1),(!l()||v(s.me))&&F("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0643"))}let xe=(P,X)=>{let[J,mt]=X.split("/");J!==s.me&&A(J)&&(!mt||Vt(J))&&s.voice?.onRelay(J,P)},$t={NotAllowedError:"\u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627\u0646\u0639 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0633\u0645\u062D \u0644\u0647 \u0645\u0646 \u0625\u0639\u062F\u0627\u062F\u0627\u062A \u0627\u0644\u0645\u0648\u0642\u0639\u060C \u062B\u0645 \u0627\u0636\u063A\u0637 \u0627\u0644\u0632\u0631 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",NotFoundError:"\u0645\u0627 \u0644\u0642\u064A\u0646\u0627 \u0645\u0627\u064A\u0643 \u0641\u064A \u062C\u0647\u0627\u0632\u0643. \u0648\u0635\u0651\u0644 \u0633\u0645\u0627\u0639\u0629 \u0641\u064A\u0647\u0627 \u0645\u0627\u064A\u0643 \u0648\u062C\u0631\u0651\u0628.",NotReadableError:"\u0627\u0644\u0645\u0627\u064A\u0643 \u0645\u0634\u063A\u0648\u0644 \u0628\u0628\u0631\u0646\u0627\u0645\u062C \u062B\u0627\u0646\u064A. \u0627\u0642\u0641\u0644\u0647 \u0648\u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",Unsupported:"\u0647\u0630\u0627 \u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0623\u0648 \u0643\u0631\u0648\u0645."};async function te(P){if(e.unlock(),P&&!A(s.me)&&!p()){F("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0627\u0641\u0644 \u0645\u0627\u064A\u0643\u0643");return}try{await Et().setMic(P)}catch(X){F($t[X.name]??"\u0645\u0627 \u0642\u062F\u0631\u0646\u0627 \u0646\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643. \u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",6e3)}pt(),_t(!0)}let ue=P=>{let X=r.get(P);return!!X?.mic&&A(P)&&(X.sc!=="team"||Vt(P))};setInterval(()=>{if(!(!s.voice||document.hidden)){Yt("#mic").style.setProperty("--lvl",s.voice.level(s.me).toFixed(2));for(let P of document.querySelectorAll("[data-id]")){let X=s.voice.level(P.dataset.id);P.style.setProperty("--lvl",X.toFixed(2)),P.classList.toggle("talk",X>.06)}}},110);async function lt(P){let X=(tn.get("room:"+s.room)?.ids??[]).filter(mt=>mt.kind===P||mt.kind==="p"),J=Qo.get("id:"+s.room);X.sort((mt,Qt)=>(Qt.id===J)-(mt.id===J));for(let mt of X)if(await ht(mt.id,mt.id===J?1500:450))return mt;return null}async function ht(P,X){if(!navigator.locks)return!0;let J=performance.now()+X;do{if(await new Promise(Qt=>navigator.locks.request(`${"bil"}:${s.room}:${P}`,{ifAvailable:!0},re=>(Qt(!!re),re?new Promise(()=>{}):null))))return!0;await new Promise(Qt=>setTimeout(Qt,120))}while(performance.now()<J);return!1}async function ft(P,X){s.kind=P;let J=null;if(X)s.room=fs(12),s.entered=!0,s.me=fs(),history.replaceState(null,"","#"+s.room),await ht(s.me,0),s.S=X(s.me);else{J=await lt(P);let mt=tn.get("room:"+s.room);if(mt&&Date.now()-mt.t<(n.stay??Lc)&&n.valid(mt.S))s.S=mt.S,n.restore?.(mt.X);else if(J)return tn.del("room:"+s.room),history.replaceState(null,"",location.pathname),location.reload();J?(s.me=J.id,s.kind=J.kind,s.entered=J.in):(s.me=fs(),await ht(s.me,0))}Qo.set("id:"+s.room,s.me),Pt(),document.body.classList.add("in"),n.onEnter?.(X?"new":s.entered?"back":"door"),N(!1),s.entered?ct(X?"invite":null):ct(s.kind==="v"?"guest":"join"),s.net=await Uu(s.room,s.me,{cfg:t,onJson:Nt,onAudio:xe,onLink:mt=>{s.links=mt,mt&&s.bornAt===1/0&&(s.bornAt=performance.now()),pt(),mt&&_t()}}),s.net.onUp=()=>{_t(!0),U()},setInterval(()=>{_t();for(let[mt,Qt]of r)performance.now()-Qt.at>9e4&&r.delete(mt);for(let mt of o())s.S.seats[mt]&&_(s.S.seats[mt].id);R(),j()},6e3),fe()}let Pt=()=>{s.entered&&s.kind==="p"&&tn.set("last",{room:s.room,t:Date.now()})};function yt(){let P=Yt("#nm");P&&(s.myName=jo(P.value),Rr.set("store:nm",JSON.stringify(s.myName)))}function ee(P){yt(),s.entered=!0,Pt(),e.unlock(),Et().unlock(),ct(null),n.onEnter?.("in"),_t(!0),N(!1),P&&setTimeout(()=>te(!0),0)}addEventListener("pagehide",()=>s.net?.send("p",{bye:1},"p")),document.addEventListener("visibilitychange",()=>{document.visibilityState==="visible"&&(s.net?.kick(),setTimeout(()=>_t(!0),300),fe(),document.title=i)}),addEventListener("online",()=>s.net?.kick()),addEventListener("pageshow",P=>P.persisted&&s.net?.kick());let Bt=()=>{let P=location.hash.match(/^#(g-)?([2-9a-hjkmnp-z]{8,16})$/);return P&&{room:P[2],k:P[1]?"v":"p"}};addEventListener("hashchange",()=>{let P=Bt();P&&P.room!==s.room&&location.reload()});async function fe(){try{await navigator.wakeLock?.request("screen")}catch{}}function Zt(){try{for(let P of Object.keys(localStorage))P.startsWith("bil:room:")&&Date.now()-(Dc(Rr.get(P))?.t??0)>Lc&&localStorage.removeItem(P)}catch{}}async function ye(){try{let P=((await(await fetch(location.pathname,{cache:"no-store"})).text()).match(/app\.js\?v=(\w+)/)??[])[1];if(!P||P===Yp||Qo.get("upd")===P||!Y.includes(s.sheet))return;Qo.set("upd",P),location.reload()}catch{}}let z=null,se=()=>matchMedia("(display-mode: standalone)").matches||navigator.standalone===!0,de=()=>{let P=navigator.userAgent,X=/iPhone|iPad|iPod/.test(P)||/Macintosh/.test(P)&&navigator.maxTouchPoints>1,J=/Safari/.test(P)&&!/Chrome|Chromium|CriOS|Edg|OPR|Android/.test(P);return X?"\u0627\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0641\u064A \u0633\u0641\u0627\u0631\u064A\u060C \u0627\u0636\u063A\u0637 \u0632\u0631 \u0627\u0644\u0645\u0634\u0627\u0631\u0643\u0629\u060C \u062B\u0645 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 \u0627\u0644\u0634\u0627\u0634\u0629 \u0627\u0644\u0631\u0626\u064A\u0633\u064A\u0629\xBB.":J?"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \xAB\u0645\u0644\u0641\xBB \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0627\u062E\u062A\u0631 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 Dock\xBB.":/Firefox/.test(P)?"\u0641\u0627\u064A\u0631\u0641\u0648\u0643\u0633 \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u062A\u062D\u0645\u064A\u0644. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0643\u0631\u0648\u0645 \u0648\u0627\u0636\u063A\u0637 \u0646\u0641\u0633 \u0627\u0644\u0632\u0631.":"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \u0643\u0631\u0648\u0645 (\u0627\u0644\u0646\u0642\u0627\u0637 \u0627\u0644\u062B\u0644\u0627\u062B \u0641\u0648\u0642) \u0627\u062E\u062A\u0631 \u062A\u062B\u0628\u064A\u062A \u0627\u0644\u0635\u0641\u062D\u0629 \u0643\u062A\u0637\u0628\u064A\u0642. \u0625\u0630\u0627 \u0645\u0627 \u0644\u0642\u064A\u062A\u0647\u0627\u060C \u0641\u0627\u0644\u0644\u0639\u0628\u0629 \u0645\u062D\u0645\u0651\u0644\u0629 \u0639\u0646\u062F\u0643 \u0645\u0646 \u0642\u0628\u0644."};addEventListener("beforeinstallprompt",P=>{P.preventDefault(),z=P}),addEventListener("appinstalled",()=>{z=null,F("\u062A\u062D\u0645\u0651\u0644\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643"),s.sheet==="home"&&ct("home")});let we=[];function At(P){let X=Array.isArray(P)?P:P?.games;if(!Array.isArray(X))return;let J=M().replace(/\/$/,"");we=X.map(mt=>({name:String(mt?.name??mt?.title??"").slice(0,40),url:String(mt?.url??mt?.link??"")})).filter(mt=>mt.name&&/^https?:\/\//.test(mt.url)&&mt.url.replace(/\/$/,"")!==J).slice(0,30),we.length&&s.sheet==="home"&&ct("home",!0)}let Ne=()=>fetch(t.store??qp,{cache:"no-cache"}).then(P=>P.ok?P.json():null).then(At).catch(()=>{}),Wt=()=>`<label class="field"><span>\u0627\u0633\u0645\u0643 (\u0627\u062E\u062A\u064A\u0627\u0631\u064A)</span><input id="nm" maxlength="14" autocomplete="nickname" enterkeyhint="done" value="${xi(s.myName)}"></label>`,Jt=P=>`<div class="teams">${n.groups().map(X=>`<div>${X.h?`<h3>${X.h}</h3>`:""}${X.seats.map(J=>{let mt=s.S.seats[J],Qt=!mt||P&&!h(J),re=n.seatTag?.(J)??"";return P&&Qt?`<button class="seat" data-seat="${J}" aria-pressed="${s.want===J}">${re}${s.want===J?"\u0645\u0643\u0627\u0646\u0643":"\u0627\u062C\u0644\u0633 \u0647\u0646\u0627"}</button>`:`<div class="seat taken">${re}<span>${mt?xi(mt.nm||(mt.id===s.me?"\u0623\u0646\u062A":"\u0644\u0627\u0639\u0628")):n.words.empty??"\u0641\u0627\u0636\u064A"}</span></div>`}).join("")}</div>`).join("")}</div>`,L=(P,X)=>`<div class="row">${Ee("share"+P,"\u0623\u0631\u0633\u0644",X)}${Ee("copy"+P,"\u0627\u0646\u0633\u062E")}${Ee("qr"+P,"QR","slimb")}</div>`,y={home(){let P=tn.get("last"),X=P&&Date.now()-P.t<(n.stay??Lc)&&tn.get("room:"+P.room)?.S,J=!1;try{J=n.valid(X)&&n.resumable(X)}catch{}return`<h1>${n.title[0]}${n.title[1]?` <span lang="en" dir="ltr">${n.title[1]}</span>`:""}</h1><p>${n.words.home}</p><div class="row">${Ee("setup","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629","main")}${J?Ee("resume","\u0627\u0631\u062C\u0639 \u0644\u062C\u0644\u0633\u062A\u0643"):Ee("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}</div><div class="row slim">${se()?"":Ee("install","\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643")}${we.length?Ee("store","\u0623\u0644\u0639\u0627\u0628\u0646\u0627","slimb"):""}</div>`},store:()=>`<h2>\u0623\u0644\u0639\u0627\u0628\u0646\u0627</h2><div class="list">${we.map(P=>`<a class="lnk" href="${xi(P.url)}">${xi(P.name)}</a>`).join("")}${Ee("close","\u0631\u062C\u0648\u0639")}</div>`,setup:()=>`<h2>\u062C\u0647\u0651\u0632 \u0627\u0644\u062C\u0644\u0633\u0629</h2>${n.setup(s.opt)}${Wt()}<div class="row">${Ee("new","\u0627\u0641\u062A\u062D \u0627\u0644\u062C\u0644\u0633\u0629","main")}${Ee("home","\u0631\u062C\u0648\u0639")}</div>`,install:()=>`<h2>\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643</h2><p>${de()}</p><div class="row">${Ee("close","\u0631\u062C\u0648\u0639","main")}</div>`,invite(){let P=!S()&&!s.S.over,X=u()&&!s.S.on&&n.canStart();return`<h2>${P?"\u0623\u0631\u0633\u0644 \u0627\u0644\u0631\u0627\u0628\u0637 \u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641 \u064A\u062D\u0636\u0631\u0648\u0646"}</h2><p class="sub">${n.ruleText(s.S)}</p>${n.showSeats?.()===!1?"":Jt(!1)}
      ${P?`<div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646</b><span>${n.words.pLink()}</span>${L("P","main")}</div>`:""}
      <div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641</b><span>${n.words.gLink}</span>${L("G",P?"":"main")}</div>
      ${X?`<div class="row slim">${Ee("startNow",n.words.start(),"main")}</div>`:""}${s.S.on||s.backTo?`<div class="row slim">${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`:""}`},qr:()=>`<h2>${dt==="P"?"\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641"}</h2><p class="sub">\u064A\u0648\u062C\u0651\u0647 \u0643\u0627\u0645\u064A\u0631\u0627 \u062C\u0648\u0627\u0644\u0647 \u0639\u0644\u0649 \u0627\u0644\u0631\u0645\u0632 \u0648\u062A\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0646\u062F\u0647.</p><div class="qr">${St(dt==="P"?C():T())}</div><div class="row">${Ee("close","\u0631\u062C\u0648\u0639","main")}</div>`,tips:()=>`<h2>\u0643\u064A\u0641 \u0623\u0644\u0639\u0628</h2><ol class="tips">${n.tips().map(([P,X])=>`<li><b>${P}</b> ${X}</li>`).join("")}</ol><div class="row">${Ee("tipsOk",s.room?"\u0641\u0647\u0645\u062A\u060C \u0646\u0644\u0639\u0628":"\u0631\u062C\u0648\u0639","main")}</div>`,join(){let P=o().some(h);return S()&&o().every(h)?`<h2>\u0627\u0644\u0645\u0642\u0627\u0639\u062F \u0645\u0643\u062A\u0645\u0644\u0629</h2><p>\u062A\u0642\u062F\u0631 \u062A\u062D\u0636\u0631 \u0643\u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646.</p>${Wt()}<div class="row">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}${Ee("mine","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629 \u062C\u062F\u064A\u062F\u0629")}</div>`:((!s.want||!o().includes(s.want)||h(s.want))&&(s.want=o().find(J=>!h(J))??null),`<h2>\u0635\u0627\u062D\u0628\u0643 \u064A\u062F\u0639\u0648\u0643 \u0644\u0644\u0639\u0628</h2>${P?`<p class="sub">${n.ruleText(s.S)}</p>`:""}${n.showSeats?.()===!1?`<p>${P?n.words.waits:"\u0627\u062F\u062E\u0644\u060C \u0648\u062A\u0628\u062F\u0623 \u0627\u0644\u0644\u0639\u0628\u0629 \u0623\u0648\u0644 \u0645\u0627 \u064A\u0643\u0648\u0646 \u0635\u0627\u062D\u0628\u0643 \u0641\u0627\u062A\u062D \u0627\u0644\u0635\u0641\u062D\u0629."}</p>`:Jt(!0)}${Wt()}<div class="row">${Ee("inMic","\u0627\u062F\u062E\u0644 \u0648\u0643\u0644\u0651\u0645\u0647\u0645","main")}${Ee("inQuiet","\u0627\u062F\u062E\u0644 \u0628\u062F\u0648\u0646 \u0645\u0627\u064A\u0643")}</div><div class="row slim">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641")}</div>`)},guest:()=>`<h2>\u0623\u0646\u062A \u0645\u062F\u0639\u0648 \u062A\u062D\u0636\u0631 \u0627\u0644\u0644\u0639\u0628\u0629</h2><p>\u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646. ${s.S.pm.open?"\u0648\u0645\u0627\u064A\u0643\u0643 \u064A\u0634\u062A\u063A\u0644 \u0625\u0630\u0627 \u0636\u063A\u0637\u062A\u0647.":"\u0648\u0645\u0627\u064A\u0643\u0643 \u0645\u0642\u0641\u0648\u0644 \u0644\u064A\u0646 \u064A\u0641\u062A\u062D\u0647 \u0627\u0644\u0631\u0626\u064A\u0633."}</p>${Wt()}<div class="row">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}</div>`,people(){let P=m(),X=u(),J=!l()&&s.entered,mt=s.S.pm.mute.filter(re=>a(re)),Qt=(re,Oe)=>`<div class="man" data-id="${xi(re)}"><i class="ear"></i><span>${xi(Oe)}${v(re)?"\u060C \u0645\u0643\u062A\u0648\u0645":r.get(re)?.mic&&A(re)?"\u060C \u0645\u0627\u064A\u0643\u0647 \u0634\u063A\u0651\u0627\u0644":""}</span>${X&&re!==s.me?`<button data-mute="${xi(re)}">${v(re)?"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0647":"\u0627\u0643\u062A\u0645\u0647"}</button>`:""}</div>`;return`<h2>\u0627\u0644\u062D\u0636\u0648\u0631</h2>${X?`<p class="sub">${s.S.pm.open?"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0641\u062A\u0648\u062D\u0629: \u0643\u0644 \u0636\u064A\u0641 \u064A\u0634\u063A\u0651\u0644 \u0645\u0627\u064A\u0643\u0647 \u0628\u0646\u0641\u0633\u0647.":"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0642\u0641\u0648\u0644\u0629: \u064A\u0633\u0645\u0639\u0648\u0646 \u0628\u0633."}</p><div class="row">${Ee("gOpen",s.S.pm.open?"\u0627\u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641","main")}${P.length&&s.S.pm.open?Ee("gMute",P.every(v)?"\u0627\u0641\u062A\u062D \u0644\u0644\u0643\u0644":"\u0627\u0643\u062A\u0645 \u0627\u0644\u0643\u0644"):""}</div>`:""}<div class="men">${J?Qt(s.me,s.myName||"\u0623\u0646\u062A"):""}${[...P,...mt].map(re=>Qt(re,x(re))).join("")}${!P.length&&!J&&!mt.length?"<p>\u0645\u0627 \u062F\u062E\u0644 \u0636\u064A\u0648\u0641 \u0644\u0644\u062D\u064A\u0646.</p>":""}</div><div class="row slim">${Ee("invite","\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641")}${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},...n.sheets},Y=["home","setup","join","guest","store","door"],dt="P",rt=()=>Y.includes(s.sheet)||!s.room;function St(P){let X=Hu(0,"M");X.addData(P),X.make();let J=X.getModuleCount(),mt="";for(let Qt=0;Qt<J;Qt++)for(let re=0;re<J;re++)X.isDark(Qt,re)&&(mt+=`M${re} ${Qt}h1v1h-1z`);return`<svg viewBox="-3 -3 ${J+6} ${J+6}" role="img" aria-label="\u0631\u0645\u0632 QR \u0644\u0644\u0631\u0627\u0628\u0637" shape-rendering="crispEdges"><rect x="-3" y="-3" width="${J+6}" height="${J+6}" fill="#fff"/><path d="${mt}" fill="#12302b"/></svg>`}function ct(P,X){let J=Yt("#sheet"),mt=Yt("#sheetIn"),Qt=P?y[P]():"";if(X&&s.sheet===P){let re=Yt("#nm"),Oe=re?.value,Xe=document.activeElement===re&&re,rn=Xe&&re.selectionStart;if(mt._h===Qt)return;if(mt._h=Qt,mt.innerHTML=Qt,re&&Yt("#nm")&&(Yt("#nm").value=Oe,Xe)){Yt("#nm").focus();try{Yt("#nm").setSelectionRange(rn,rn)}catch{}}return n.onSheet?.(P,!0),it()}s.sheet=P,document.body.classList.toggle("home",!!P&&rt()),J.classList.toggle("open",!!P),J.dataset.k=P??"",P&&(mt._h=Qt,mt.innerHTML=Qt,mt.scrollTop=0),Yt("#hud").inert=!!P&&rt(),n.onSheet?.(P,!1),it()}function it(){let P=document.documentElement.style;P.setProperty("--dock",(innerWidth>innerHeight?0:Yt("#dock").offsetHeight)+"px"),P.setProperty("--foe",Yt("#foe").offsetHeight+"px"),n.inset({W:innerWidth,H:innerHeight,wide:innerWidth>innerHeight,home:document.body.classList.contains("home"),sheet:s.sheet?Yt("#sheet").offsetHeight:0,sheetW:s.sheet?Yt("#sheet").offsetWidth:0,foe:Yt("#foe").offsetHeight,dock:Yt("#dock").offsetHeight,col:Yt("#hud").offsetWidth})}addEventListener("resize",()=>setTimeout(it,30));let st=new ResizeObserver(()=>it());st.observe(Yt("#dock")),st.observe(Yt("#foe"));let vt;function F(P,X=3200){let J=Yt("#toast");J.textContent=P,J.classList.add("show"),clearTimeout(vt),vt=setTimeout(()=>J.classList.remove("show"),X)}async function ot(P){try{await navigator.clipboard.writeText(P)}catch{let X=Object.assign(document.createElement("textarea"),{value:P});document.body.append(X),X.select(),document.execCommand("copy"),X.remove()}F("\u0627\u0646\u062A\u0633\u062E \u0627\u0644\u0631\u0627\u0628\u0637")}async function et(P){if(navigator.share)try{await navigator.share({url:P})}catch(X){X.name!=="AbortError"&&ot(P)}else open("https://wa.me/?text="+encodeURIComponent(P),"_blank","noopener")}let bt=null,gt=()=>{bt=s.backTo,s.backTo="invite",ct("qr")},Mt={setup(){ct("setup")},home(){yt(),ct("home")},new(){yt(),tn.set("opt",s.opt),ft("p",P=>n.create(P,s.opt,s.myName))},resume(){location.hash=tn.get("last").room,location.reload()},mine(){history.replaceState(null,"",location.pathname),location.reload()},invite(){s.backTo=s.sheet==="people"?"people":"menu",ct("invite")},close(){let P=s.backTo==="menu"&&s.sheet==="invite"?null:s.backTo;s.backTo=s.sheet==="qr"?bt:null,ct(P)},store(){s.backTo="home",ct("store")},async install(){if(!z)return yt(),s.backTo=s.sheet,ct("install");let P=z;z=null,P.prompt(),(await P.userChoice).outcome!=="accepted"&&(z=P),s.sheet==="home"&&ct("home")},shareP:()=>et(C()),copyP:()=>ot(C()),shareG:()=>et(T()),copyG:()=>ot(T()),qrP(){dt="P",gt()},qrG(){dt="G",gt()},tips(){s.backTo=null,ct("tips")},tipsOk(){tn.set("seen",1),ct(s.room?null:"home"),pt()},people(){s.backTo=null,ct("people")},gOpen(){E({open:!s.S.pm.open,ok:[]}),R(),ct("people",!0)},gMute(){let P=m(),X=P.every(v);E({mute:X?s.S.pm.mute.filter(J=>!P.includes(J)):[...new Set([...s.S.pm.mute,...P])].slice(-60)}),R(),ct("people",!0)},startNow(){n.start?n.start():k({},!0)},inMic:()=>ee(!0),inQuiet:()=>ee(!1),asGuest(){s.kind="v",ee(!1)},...n.act};Yt("#sheet").addEventListener("click",P=>{let X=P.target.closest("button");if(!(!X||X.disabled)){if(e.unlock(),s.voice?.unlock(),X.dataset.set){let J=X.dataset.v;return s.opt={...s.opt,[X.dataset.set]:typeof n.defaults[X.dataset.set]=="number"?+J:J},ct("setup",!0)}if(X.dataset.seat)return s.want=X.dataset.seat,ct("join",!0);if(X.dataset.mute)return O(X.dataset.mute,!v(X.dataset.mute)),R(),ct("people",!0);n.onClick?.(X)||Mt[X.id]?.()}}),Yt("#sheet").addEventListener("keydown",P=>{P.key==="Enter"&&P.target.id==="nm"&&(P.preventDefault(),P.target.blur())}),Yt("#mic").onclick=()=>te(!s.voice?.micOn),Yt("#crowd").onclick=()=>{s.backTo=null,ct("people")},Yt("#hear").onclick=()=>{s.voice?.unlock(),pt()};let Gt=()=>{s.backTo=null,ct(s.sheet==="menu"?null:!s.S.on&&l()?"invite":"menu")};Yt("#menu").onclick=()=>n.onMenu?.()||Gt();let ie=Yt("#scope");ie&&(ie.onclick=()=>{wt=!0,Et().setScope(s.voice.scope==="team"?"all":"team"),F(s.voice.scope==="team"?"\u0635\u0648\u062A\u0643 \u0627\u0644\u062D\u064A\u0646 \u064A\u0648\u0635\u0644 \u0644\u0634\u0631\u064A\u0643\u0643 \u0641\u0642\u0637":"\u0627\u0644\u062D\u064A\u0646 \u064A\u0633\u0645\u0639\u0643 \u0627\u0644\u0643\u0644\u060C \u0648\u0645\u0639\u0647\u0645 \u0627\u0644\u0636\u064A\u0648\u0641"),pt(),_t(!0)}),Yt("#sit").onclick=()=>{let P=Yt("#sit").dataset.k;P&&K(P)};function pt(){if(!s.room)return;let P=l(),X=s.entered&&!P,J=s.voice,mt=!!J?.micOn,Qt=Yt("#mic"),re=s.entered&&A(s.me);Qt.classList.toggle("on",mt),Qt.setAttribute("aria-pressed",mt),Qt.hidden=!!X&&!re,si("#micLabel",mt?"\u0627\u0644\u0645\u0627\u064A\u0643 \u0634\u063A\u0651\u0627\u0644":P&&v(s.me)?"\u0645\u0627\u064A\u0643\u0643 \u0645\u0643\u062A\u0648\u0645":"\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643");let Oe=m().length+(X?1:0);if(Yt("#crowd").hidden=!Oe,ds("#crowd",`<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="8" r="4"/><path d="M4.5 20c.8-4 3.700-6 7.500-6s6.700 2 7.500 6"/></svg><span>${fn(Oe)}</span>`),Yt("#crowd").setAttribute("aria-label",`\u0627\u0644\u062D\u0636\u0648\u0631 ${fn(Oe)}`),ie){let Ue=J?J.scope==="team":It();ie.hidden=!(It()&&P),ie.classList.toggle("all",!Ue),si("#scope",Ue?"\u064A\u0633\u0645\u0639\u0643: \u0634\u0631\u064A\u0643\u0643":"\u064A\u0633\u0645\u0639\u0643: \u0627\u0644\u0643\u0644")}let Xe=J?[...J.links].filter(([Ue])=>mt||r.get(Ue)?.mic).map(([,Ue])=>Ue.mode):[];si("#voice",J?.blocked?"":Xe.includes("relay")?"\u0627\u0644\u0635\u0648\u062A \u0639\u0628\u0631 \u062E\u0627\u062F\u0645 \u0648\u0633\u064A\u0637 (\u062A\u0623\u062E\u064A\u0631 \u0628\u0633\u064A\u0637)":""),Yt("#hear").hidden=!J?.blocked;let rn=X&&s.S.on&&!n.isOver?.()?o().find(w):null,Fn=Yt("#vacant");Fn.hidden=!rn||s.kind==="p",rn&&(si("#vacantText",s.S.seats[rn]?`${g(rn)} \u063A\u0627\u064A\u0628`:n.words.vacant??"\u0641\u064A\u0647 \u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A"),Yt("#sit").dataset.k=rn),n.hud(),document.hidden&&document.body.classList.contains("mine")&&(document.title="\u062F\u0648\u0631\u0643: "+i)}let Xt=(P,X="")=>{let J=s.S.seats[P];if(!J)return'<span class="chip empty">\u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A</span>';let mt=J.id===s.me?s.voice?.micOn:ue(J.id);return`<span class="chip ${h(P)?"":"away"} ${mt?"mic":""} ${X}" data-id="${xi(J.id)}"><i class="ear"></i><span>${xi(g(P))}</span></span>`};function Kt(){Zt();let P=Bt();P?(s.room=P.room,ft(P.k)):ct("home"),document.body.classList.add("ready"),ye(),Ne(),document.fonts?.ready.then(it)}return Object.assign(s,{seatsNow:o,seatOf:a,mySeat:l,alive:c,present:h,boss:f,amBoss:u,goneFor:_,freeSeat:w,full:S,guests:m,nameOf:g,personName:x,speaks:A,muted:v,mute:O,setPerm:E,changed:N,commit:I,setSeats:k,takeSeat:K,publish:U,hi:_t,onJson:Nt,refresh:j,mic:te,audible:ue,sameTeam:Vt,show:ct,insets:it,toast:F,hud:pt,chip:Xt,seatList:Jt,ACT:Mt,start:Kt,store:tn,send:(P,X,J)=>s.net?.send(P,X,J??P),tell:(P,X)=>s.net?.send("x",{...X,k:"app",to:P},"x"),pLink:C,gLink:T,TITLE:i,isEntry:rt})}var bf=0,xh=1,wf=2;var Mo=1,Tf=2,hr=3,es=0,ln=1,In=2,bs=0,ur=1,yh=2,vh=3,Mh=4,Ef=5;var ws=100,Af=101,Rf=102,Cf=103,Pf=104,If=200,Lf=201,Df=202,Nf=203,Sh=204,bh=205,Uf=206,Ff=207,Of=208,Bf=209,kf=210,zf=211,Hf=212,Gf=213,Vf=214,Ta=0,Ea=1,Aa=2,js=3,Ra=4,Ca=5,Pa=6,Ia=7,ol=0,Wf=1,Xf=2,fi=0,wh=1,Th=2,Eh=3,Ah=4,Rh=5,Ch=6,So=7;var Ph=300,Ts=301,fr=302,al=303,ll=304,tr=1e3,oi=1001,La=1002,nn=1003,qf=1004;var bo=1005;var yn=1006,cl=1007;var Pi=1008;var wn=1009,Ih=1010,Lh=1011,dr=1012,hl=1013,Zn=1014,zn=1015,Jn=1016,ul=1017,fl=1018,Es=1020,Dh=35902,Nh=35899,Uh=1021,Fh=1022,Kn=1023,Ei=1026,Ii=1027,dl=1028,pl=1029,ns=1030,ml=1031;var gl=1033,wo=33776,To=33777,Eo=33778,Ao=33779,_l=35840,xl=35841,yl=35842,vl=35843,Ml=36196,Sl=37492,bl=37496,wl=37488,Tl=37489,Ro=37490,El=37491,Al=37808,Rl=37809,Cl=37810,Pl=37811,Il=37812,Ll=37813,Dl=37814,Nl=37815,Ul=37816,Fl=37817,Ol=37818,Bl=37819,kl=37820,zl=37821,Hl=36492,Gl=36494,Vl=36495,Wl=36283,Xl=36284,Co=36285,ql=36286;var kr=2300,Da=2301,ba=2302,rh=2303,oh=2400,ah=2401,lh=2402;var Yf=3200;var Po=0,$f=1,Li="",xn="srgb",zr="srgb-linear",Hr="linear",Le="srgb";var wa=7680;var Zf=519,Jf=512,Kf=513,Qf=514,Oh=515,jf=516,td=517,Bh=518,kh=519,ed=35044;var zh="300 es",Bn=2e3,er=2001;function $p(n){for(let t=n.length-1;t>=0;--t)if(n[t]>=65535)return!0;return!1}function Zp(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function Gr(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function nd(){let n=Gr("canvas");return n.style.display="block",n}var Vu={},nr=null;function Hh(...n){let t="THREE."+n.shift();nr?nr("log",t,...n):console.log(t,...n)}function id(n){let t=n[0];if(typeof t=="string"&&t.startsWith("TSL:")){let e=n[1];e&&e.isStackTrace?n[0]+=" "+e.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function jt(...n){n=id(n);let t="THREE."+n.shift();if(nr)nr("warn",t,...n);else{let e=n[0];e&&e.isStackTrace?console.warn(e.getError(t)):console.warn(t,...n)}}function ne(...n){n=id(n);let t="THREE."+n.shift();if(nr)nr("error",t,...n);else{let e=n[0];e&&e.isStackTrace?console.error(e.getError(t)):console.error(t,...n)}}function xs(...n){let t=n.join(" ");t in Vu||(Vu[t]=!0,jt(...n))}function sd(n,t,e){return new Promise(function(i,s){function r(){switch(n.clientWaitSync(t,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:s();break;case n.TIMEOUT_EXPIRED:setTimeout(r,e);break;default:i()}}setTimeout(r,e)})}var rd={[Ta]:Ta,[Aa]:Pa,[Ra]:Ra,[js]:Ca,[Ea]:Ea,[Pa]:Aa,[Ia]:Ia,[Ca]:js},li=class{addEventListener(t,e){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[t]===void 0&&(i[t]=[]),i[t].indexOf(e)===-1&&i[t].push(e)}hasEventListener(t,e){let i=this._listeners;return i===void 0?!1:i[t]!==void 0&&i[t].indexOf(e)!==-1}removeEventListener(t,e){let i=this._listeners;if(i===void 0)return;let s=i[t];if(s!==void 0){let r=s.indexOf(e);r!==-1&&s.splice(r,1)}}dispatchEvent(t){let e=this._listeners;if(e===void 0)return;let i=e[t.type];if(i!==void 0){t.target=this;let s=i.slice(0);for(let r=0,o=s.length;r<o;r++)s[r].call(this,t);t.target=null}}},dn=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var Nc=Math.PI/180,Na=180/Math.PI;function pr(){let n=Math.random()*4294967295|0,t=Math.random()*4294967295|0,e=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(dn[n&255]+dn[n>>8&255]+dn[n>>16&255]+dn[n>>24&255]+"-"+dn[t&255]+dn[t>>8&255]+"-"+dn[t>>16&15|64]+dn[t>>24&255]+"-"+dn[e&63|128]+dn[e>>8&255]+"-"+dn[e>>16&255]+dn[e>>24&255]+dn[i&255]+dn[i>>8&255]+dn[i>>16&255]+dn[i>>24&255]).toLowerCase()}function _e(n,t,e){return Math.max(t,Math.min(e,n))}function Jp(n,t){return(n%t+t)%t}function Uc(n,t,e){return(1-e)*n+e*t}function od(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function Gh(n){switch(n.constructor){case Uint32Array:return 4294967295;case Uint16Array:return 65535;case Uint8Array:case Uint8ClampedArray:return 255;case Int32Array:return 2147483647;case Int16Array:return 32767;case Int8Array:return 127;default:return}}function Kp(n,t){if(t.constructor===Float32Array)return n;let e=Gh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.max(n/e,-1)}function Qp(n,t){if(t.constructor===Float32Array)return n;let e=Gh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.round(n*e)}var $h=class $h{constructor(t=0,e=0){this.x=t,this.y=e}get width(){return this.x}set width(t){this.x=t}get height(){return this.y}set height(t){this.y=t}set(t,e){return this.x=t,this.y=e,this}setScalar(t){return this.x=t,this.y=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;default:throw new Error("THREE.Vector2: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;default:throw new Error("THREE.Vector2: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y)}copy(t){return this.x=t.x,this.y=t.y,this}add(t){return this.x+=t.x,this.y+=t.y,this}addScalar(t){return this.x+=t,this.y+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this}subScalar(t){return this.x-=t,this.y-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this}multiply(t){return this.x*=t.x,this.y*=t.y,this}multiplyScalar(t){return this.x*=t,this.y*=t,this}divide(t){return this.x/=t.x,this.y/=t.y,this}divideScalar(t){return this.multiplyScalar(1/t)}applyMatrix3(t){let e=this.x,i=this.y,s=t.elements;return this.x=s[0]*e+s[3]*i+s[6],this.y=s[1]*e+s[4]*i+s[7],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this}clamp(t,e){return this.x=_e(this.x,t.x,e.x),this.y=_e(this.y,t.y,e.y),this}clampScalar(t,e){return this.x=_e(this.x,t,e),this.y=_e(this.y,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(_e(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(t){return this.x*t.x+this.y*t.y}cross(t){return this.x*t.y-this.y*t.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(_e(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y;return e*e+i*i}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this}equals(t){return t.x===this.x&&t.y===this.y}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this}rotateAround(t,e){let i=Math.cos(e),s=Math.sin(e),r=this.x-t.x,o=this.y-t.y;return this.x=r*i-o*s+t.x,this.y=r*s+o*i+t.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}};$h.prototype.isVector2=!0;var xt=$h,bn=class{constructor(t=0,e=0,i=0,s=1){this.isQuaternion=!0,this._x=t,this._y=e,this._z=i,this._w=s}static slerpFlat(t,e,i,s,r,o,a){let l=i[s+0],c=i[s+1],h=i[s+2],f=i[s+3],u=r[o+0],d=r[o+1],_=r[o+2],S=r[o+3];if(f!==S||l!==u||c!==d||h!==_){let m=l*u+c*d+h*_+f*S;m<0&&(u=-u,d=-d,_=-_,S=-S,m=-m);let g=1-a;if(m<.9995){let x=Math.acos(m),w=Math.sin(x);g=Math.sin(g*x)/w,a=Math.sin(a*x)/w,l=l*g+u*a,c=c*g+d*a,h=h*g+_*a,f=f*g+S*a}else{l=l*g+u*a,c=c*g+d*a,h=h*g+_*a,f=f*g+S*a;let x=1/Math.sqrt(l*l+c*c+h*h+f*f);l*=x,c*=x,h*=x,f*=x}}t[e]=l,t[e+1]=c,t[e+2]=h,t[e+3]=f}static multiplyQuaternionsFlat(t,e,i,s,r,o){let a=i[s],l=i[s+1],c=i[s+2],h=i[s+3],f=r[o],u=r[o+1],d=r[o+2],_=r[o+3];return t[e]=a*_+h*f+l*d-c*u,t[e+1]=l*_+h*u+c*f-a*d,t[e+2]=c*_+h*d+a*u-l*f,t[e+3]=h*_-a*f-l*u-c*d,t}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get w(){return this._w}set w(t){this._w=t,this._onChangeCallback()}set(t,e,i,s){return this._x=t,this._y=e,this._z=i,this._w=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(t){return this._x=t.x,this._y=t.y,this._z=t.z,this._w=t.w,this._onChangeCallback(),this}setFromEuler(t,e=!0){let i=t._x,s=t._y,r=t._z,o=t._order,a=Math.cos,l=Math.sin,c=a(i/2),h=a(s/2),f=a(r/2),u=l(i/2),d=l(s/2),_=l(r/2);switch(o){case"XYZ":this._x=u*h*f+c*d*_,this._y=c*d*f-u*h*_,this._z=c*h*_+u*d*f,this._w=c*h*f-u*d*_;break;case"YXZ":this._x=u*h*f+c*d*_,this._y=c*d*f-u*h*_,this._z=c*h*_-u*d*f,this._w=c*h*f+u*d*_;break;case"ZXY":this._x=u*h*f-c*d*_,this._y=c*d*f+u*h*_,this._z=c*h*_+u*d*f,this._w=c*h*f-u*d*_;break;case"ZYX":this._x=u*h*f-c*d*_,this._y=c*d*f+u*h*_,this._z=c*h*_-u*d*f,this._w=c*h*f+u*d*_;break;case"YZX":this._x=u*h*f+c*d*_,this._y=c*d*f+u*h*_,this._z=c*h*_-u*d*f,this._w=c*h*f-u*d*_;break;case"XZY":this._x=u*h*f-c*d*_,this._y=c*d*f-u*h*_,this._z=c*h*_+u*d*f,this._w=c*h*f+u*d*_;break;default:jt("Quaternion: .setFromEuler() encountered an unknown order: "+o)}return e===!0&&this._onChangeCallback(),this}setFromAxisAngle(t,e){let i=e/2,s=Math.sin(i);return this._x=t.x*s,this._y=t.y*s,this._z=t.z*s,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(t){let e=t.elements,i=e[0],s=e[4],r=e[8],o=e[1],a=e[5],l=e[9],c=e[2],h=e[6],f=e[10],u=i+a+f;if(u>0){let d=.5/Math.sqrt(u+1);this._w=.25/d,this._x=(h-l)*d,this._y=(r-c)*d,this._z=(o-s)*d}else if(i>a&&i>f){let d=2*Math.sqrt(1+i-a-f);this._w=(h-l)/d,this._x=.25*d,this._y=(s+o)/d,this._z=(r+c)/d}else if(a>f){let d=2*Math.sqrt(1+a-i-f);this._w=(r-c)/d,this._x=(s+o)/d,this._y=.25*d,this._z=(l+h)/d}else{let d=2*Math.sqrt(1+f-i-a);this._w=(o-s)/d,this._x=(r+c)/d,this._y=(l+h)/d,this._z=.25*d}return this._onChangeCallback(),this}setFromUnitVectors(t,e){let i=t.dot(e)+1;return i<1e-8?(i=0,Math.abs(t.x)>Math.abs(t.z)?(this._x=-t.y,this._y=t.x,this._z=0,this._w=i):(this._x=0,this._y=-t.z,this._z=t.y,this._w=i)):(this._x=t.y*e.z-t.z*e.y,this._y=t.z*e.x-t.x*e.z,this._z=t.x*e.y-t.y*e.x,this._w=i),this.normalize()}angleTo(t){return 2*Math.acos(Math.abs(_e(this.dot(t),-1,1)))}rotateTowards(t,e){let i=this.angleTo(t);if(i===0)return this;let s=Math.min(1,e/i);return this.slerp(t,s),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(t){return this._x*t._x+this._y*t._y+this._z*t._z+this._w*t._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let t=this.length();return t===0?(this._x=0,this._y=0,this._z=0,this._w=1):(t=1/t,this._x=this._x*t,this._y=this._y*t,this._z=this._z*t,this._w=this._w*t),this._onChangeCallback(),this}multiply(t){return this.multiplyQuaternions(this,t)}premultiply(t){return this.multiplyQuaternions(t,this)}multiplyQuaternions(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=e._x,l=e._y,c=e._z,h=e._w;return this._x=i*h+o*a+s*c-r*l,this._y=s*h+o*l+r*a-i*c,this._z=r*h+o*c+i*l-s*a,this._w=o*h-i*a-s*l-r*c,this._onChangeCallback(),this}slerp(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=this.dot(t);a<0&&(i=-i,s=-s,r=-r,o=-o,a=-a);let l=1-e;if(a<.9995){let c=Math.acos(a),h=Math.sin(c);l=Math.sin(l*c)/h,e=Math.sin(e*c)/h,this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this._onChangeCallback()}else this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this.normalize();return this}slerpQuaternions(t,e,i){return this.copy(t).slerp(e,i)}random(){let t=2*Math.PI*Math.random(),e=2*Math.PI*Math.random(),i=Math.random(),s=Math.sqrt(1-i),r=Math.sqrt(i);return this.set(s*Math.sin(t),s*Math.cos(t),r*Math.sin(e),r*Math.cos(e))}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._w===this._w}fromArray(t,e=0){return this._x=t[e],this._y=t[e+1],this._z=t[e+2],this._w=t[e+3],this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._w,t}fromBufferAttribute(t,e){return this._x=t.getX(e),this._y=t.getY(e),this._z=t.getZ(e),this._w=t.getW(e),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},Zh=class Zh{constructor(t=0,e=0,i=0){this.x=t,this.y=e,this.z=i}set(t,e,i){return i===void 0&&(i=this.z),this.x=t,this.y=e,this.z=i,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;default:throw new Error("THREE.Vector3: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("THREE.Vector3: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this}multiplyVectors(t,e){return this.x=t.x*e.x,this.y=t.y*e.y,this.z=t.z*e.z,this}applyEuler(t){return this.applyQuaternion(Wu.setFromEuler(t))}applyAxisAngle(t,e){return this.applyQuaternion(Wu.setFromAxisAngle(t,e))}applyMatrix3(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[3]*i+r[6]*s,this.y=r[1]*e+r[4]*i+r[7]*s,this.z=r[2]*e+r[5]*i+r[8]*s,this}applyNormalMatrix(t){return this.applyMatrix3(t).normalize()}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=t.elements,o=1/(r[3]*e+r[7]*i+r[11]*s+r[15]);return this.x=(r[0]*e+r[4]*i+r[8]*s+r[12])*o,this.y=(r[1]*e+r[5]*i+r[9]*s+r[13])*o,this.z=(r[2]*e+r[6]*i+r[10]*s+r[14])*o,this}applyQuaternion(t){let e=this.x,i=this.y,s=this.z,r=t.x,o=t.y,a=t.z,l=t.w,c=2*(o*s-a*i),h=2*(a*e-r*s),f=2*(r*i-o*e);return this.x=e+l*c+o*f-a*h,this.y=i+l*h+a*c-r*f,this.z=s+l*f+r*h-o*c,this}project(t){return this.applyMatrix4(t.matrixWorldInverse).applyMatrix4(t.projectionMatrix)}unproject(t){return this.applyMatrix4(t.projectionMatrixInverse).applyMatrix4(t.matrixWorld)}transformDirection(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[4]*i+r[8]*s,this.y=r[1]*e+r[5]*i+r[9]*s,this.z=r[2]*e+r[6]*i+r[10]*s,this.normalize()}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this}divideScalar(t){return this.multiplyScalar(1/t)}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this}clamp(t,e){return this.x=_e(this.x,t.x,e.x),this.y=_e(this.y,t.y,e.y),this.z=_e(this.z,t.z,e.z),this}clampScalar(t,e){return this.x=_e(this.x,t,e),this.y=_e(this.y,t,e),this.z=_e(this.z,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(_e(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this}cross(t){return this.crossVectors(this,t)}crossVectors(t,e){let i=t.x,s=t.y,r=t.z,o=e.x,a=e.y,l=e.z;return this.x=s*l-r*a,this.y=r*o-i*l,this.z=i*a-s*o,this}projectOnVector(t){let e=t.lengthSq();if(e===0)return this.set(0,0,0);let i=t.dot(this)/e;return this.copy(t).multiplyScalar(i)}projectOnPlane(t){return Fc.copy(this).projectOnVector(t),this.sub(Fc)}reflect(t){return this.sub(Fc.copy(t).multiplyScalar(2*this.dot(t)))}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(_e(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y,s=this.z-t.z;return e*e+i*i+s*s}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)+Math.abs(this.z-t.z)}setFromSpherical(t){return this.setFromSphericalCoords(t.radius,t.phi,t.theta)}setFromSphericalCoords(t,e,i){let s=Math.sin(e)*t;return this.x=s*Math.sin(i),this.y=Math.cos(e)*t,this.z=s*Math.cos(i),this}setFromCylindrical(t){return this.setFromCylindricalCoords(t.radius,t.theta,t.y)}setFromCylindricalCoords(t,e,i){return this.x=t*Math.sin(e),this.y=i,this.z=t*Math.cos(e),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this}setFromMatrixScale(t){let e=this.setFromMatrixColumn(t,0).length(),i=this.setFromMatrixColumn(t,1).length(),s=this.setFromMatrixColumn(t,2).length();return this.x=e,this.y=i,this.z=s,this}setFromMatrixColumn(t,e){return this.fromArray(t.elements,e*4)}setFromMatrix3Column(t,e){return this.fromArray(t.elements,e*3)}setFromEuler(t){return this.x=t._x,this.y=t._y,this.z=t._z,this}setFromColor(t){return this.x=t.r,this.y=t.g,this.z=t.b,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let t=Math.random()*Math.PI*2,e=Math.random()*2-1,i=Math.sqrt(1-e*e);return this.x=i*Math.cos(t),this.y=e,this.z=i*Math.sin(t),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}};Zh.prototype.isVector3=!0;var W=Zh,Fc=new W,Wu=new bn,Jh=class Jh{constructor(t,e,i,s,r,o,a,l,c){this.elements=[1,0,0,0,1,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c)}set(t,e,i,s,r,o,a,l,c){let h=this.elements;return h[0]=t,h[1]=s,h[2]=a,h[3]=e,h[4]=r,h[5]=l,h[6]=i,h[7]=o,h[8]=c,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],this}extractBasis(t,e,i){return t.setFromMatrix3Column(this,0),e.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(t){let e=t.elements;return this.set(e[0],e[4],e[8],e[1],e[5],e[9],e[2],e[6],e[10]),this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[3],l=i[6],c=i[1],h=i[4],f=i[7],u=i[2],d=i[5],_=i[8],S=s[0],m=s[3],g=s[6],x=s[1],w=s[4],M=s[7],C=s[2],T=s[5],p=s[8];return r[0]=o*S+a*x+l*C,r[3]=o*m+a*w+l*T,r[6]=o*g+a*M+l*p,r[1]=c*S+h*x+f*C,r[4]=c*m+h*w+f*T,r[7]=c*g+h*M+f*p,r[2]=u*S+d*x+_*C,r[5]=u*m+d*w+_*T,r[8]=u*g+d*M+_*p,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[3]*=t,e[6]*=t,e[1]*=t,e[4]*=t,e[7]*=t,e[2]*=t,e[5]*=t,e[8]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8];return e*o*h-e*a*c-i*r*h+i*a*l+s*r*c-s*o*l}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],f=h*o-a*c,u=a*l-h*r,d=c*r-o*l,_=e*f+i*u+s*d;if(_===0)return this.set(0,0,0,0,0,0,0,0,0);let S=1/_;return t[0]=f*S,t[1]=(s*c-h*i)*S,t[2]=(a*i-s*o)*S,t[3]=u*S,t[4]=(h*e-s*l)*S,t[5]=(s*r-a*e)*S,t[6]=d*S,t[7]=(i*l-c*e)*S,t[8]=(o*e-i*r)*S,this}transpose(){let t,e=this.elements;return t=e[1],e[1]=e[3],e[3]=t,t=e[2],e[2]=e[6],e[6]=t,t=e[5],e[5]=e[7],e[7]=t,this}getNormalMatrix(t){return this.setFromMatrix4(t).invert().transpose()}transposeIntoArray(t){let e=this.elements;return t[0]=e[0],t[1]=e[3],t[2]=e[6],t[3]=e[1],t[4]=e[4],t[5]=e[7],t[6]=e[2],t[7]=e[5],t[8]=e[8],this}setUvTransform(t,e,i,s,r,o,a){let l=Math.cos(r),c=Math.sin(r);return this.set(i*l,i*c,-i*(l*o+c*a)+o+t,-s*c,s*l,-s*(-c*o+l*a)+a+e,0,0,1),this}scale(t,e){return xs("Matrix3: .scale() is deprecated. Use .makeScale() instead."),this.premultiply(Oc.makeScale(t,e)),this}rotate(t){return xs("Matrix3: .rotate() is deprecated. Use .makeRotation() instead."),this.premultiply(Oc.makeRotation(-t)),this}translate(t,e){return xs("Matrix3: .translate() is deprecated. Use .makeTranslation() instead."),this.premultiply(Oc.makeTranslation(t,e)),this}makeTranslation(t,e){return t.isVector2?this.set(1,0,t.x,0,1,t.y,0,0,1):this.set(1,0,t,0,1,e,0,0,1),this}makeRotation(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,i,e,0,0,0,1),this}makeScale(t,e){return this.set(t,0,0,0,e,0,0,0,1),this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<9;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<9;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t}clone(){return new this.constructor().fromArray(this.elements)}};Jh.prototype.isMatrix3=!0;var oe=Jh,Oc=new oe,Xu=new oe().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),qu=new oe().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function jp(){let n={enabled:!0,workingColorSpace:zr,spaces:{},convert:function(s,r,o){return this.enabled===!1||r===o||!r||!o||(this.spaces[r].transfer===Le&&(s.r=Ti(s.r),s.g=Ti(s.g),s.b=Ti(s.b)),this.spaces[r].primaries!==this.spaces[o].primaries&&(s.applyMatrix3(this.spaces[r].toXYZ),s.applyMatrix3(this.spaces[o].fromXYZ)),this.spaces[o].transfer===Le&&(s.r=Qs(s.r),s.g=Qs(s.g),s.b=Qs(s.b))),s},workingToColorSpace:function(s,r){return this.convert(s,this.workingColorSpace,r)},colorSpaceToWorking:function(s,r){return this.convert(s,r,this.workingColorSpace)},getPrimaries:function(s){return this.spaces[s].primaries},getTransfer:function(s){return s===Li?Hr:this.spaces[s].transfer},getToneMappingMode:function(s){return this.spaces[s].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(s,r=this.workingColorSpace){return s.fromArray(this.spaces[r].luminanceCoefficients)},define:function(s){Object.assign(this.spaces,s)},_getMatrix:function(s,r,o){return s.copy(this.spaces[o].fromXYZ).multiply(this.spaces[r].toXYZ)},_getDrawingBufferColorSpace:function(s){return this.spaces[s].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(s=this.workingColorSpace){return this.spaces[s].workingColorSpaceConfig.unpackColorSpace}},t=[.64,.33,.3,.6,.15,.06],e=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[zr]:{primaries:t,whitePoint:i,transfer:Hr,toXYZ:Xu,fromXYZ:qu,luminanceCoefficients:e,workingColorSpaceConfig:{unpackColorSpace:xn},outputColorSpaceConfig:{drawingBufferColorSpace:xn}},[xn]:{primaries:t,whitePoint:i,transfer:Le,toXYZ:Xu,fromXYZ:qu,luminanceCoefficients:e,outputColorSpaceConfig:{drawingBufferColorSpace:xn}}}),n}var be=jp();function Ti(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function Qs(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var Bs,Ua=class{static getDataURL(t,e="image/png"){if(/^data:/i.test(t.src)||typeof HTMLCanvasElement>"u")return t.src;let i;if(t instanceof HTMLCanvasElement)i=t;else{Bs===void 0&&(Bs=Gr("canvas")),Bs.width=t.width,Bs.height=t.height;let s=Bs.getContext("2d");t instanceof ImageData?s.putImageData(t,0,0):s.drawImage(t,0,0,t.width,t.height),i=Bs}return i.toDataURL(e)}static sRGBToLinear(t){if(typeof HTMLImageElement<"u"&&t instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&t instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&t instanceof ImageBitmap){let e=Gr("canvas");e.width=t.width,e.height=t.height;let i=e.getContext("2d");i.drawImage(t,0,0,t.width,t.height);let s=i.getImageData(0,0,t.width,t.height),r=s.data;for(let o=0;o<r.length;o++)r[o]=Ti(r[o]/255)*255;return i.putImageData(s,0,0),e}else if(t.data){let e=t.data.slice(0);for(let i=0;i<e.length;i++)e instanceof Uint8Array||e instanceof Uint8ClampedArray?e[i]=Math.floor(Ti(e[i]/255)*255):e[i]=Ti(e[i]);return{data:e,width:t.width,height:t.height}}else return jt("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),t}},tm=0,ir=class{constructor(t=null){this.isTextureSource=!0,Object.defineProperty(this,"id",{value:tm++}),this.uuid=pr(),this.data=t,this.dataReady=!0,this.version=0}getSize(t){let e=this.data;return typeof HTMLVideoElement<"u"&&e instanceof HTMLVideoElement?t.set(e.videoWidth,e.videoHeight,0):typeof VideoFrame<"u"&&e instanceof VideoFrame?t.set(e.displayWidth,e.displayHeight,0):e!==null?t.set(e.width||0,e.height||0,e.depth||0):t.set(0,0,0),t}set needsUpdate(t){t===!0&&this.version++}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.images[this.uuid]!==void 0)return t.images[this.uuid];let i={uuid:this.uuid,url:""},s=this.data;if(s!==null){let r;if(Array.isArray(s)){r=[];for(let o=0,a=s.length;o<a;o++)s[o].isDataTexture?r.push(Bc(s[o].image)):r.push(Bc(s[o]))}else r=Bc(s);i.url=r}return e||(t.images[this.uuid]=i),i}};function Bc(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?Ua.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(jt("Texture: Unable to serialize Texture."),{})}var em=0,kc=new W,vn=class n extends li{constructor(t=n.DEFAULT_IMAGE,e=n.DEFAULT_MAPPING,i=oi,s=oi,r=yn,o=Pi,a=Kn,l=wn,c=n.DEFAULT_ANISOTROPY,h=Li){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:em++}),this.uuid=pr(),this.name="",this.source=new ir(t),this.mipmaps=[],this.mapping=e,this.channel=0,this.wrapS=i,this.wrapT=s,this.magFilter=r,this.minFilter=o,this.anisotropy=c,this.format=a,this.internalFormat=null,this.type=l,this.offset=new xt(0,0),this.repeat=new xt(1,1),this.center=new xt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new oe,this.generateMipmaps=!0,this.mipmapsAutoUpdate=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=h,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(t&&t.depth&&t.depth>1),this.pmremVersion=0,this.isPMREMTexture=!1,this.normalized=!1}get width(){return this.source.getSize(kc).x}get height(){return this.source.getSize(kc).y}get depth(){return this.source.getSize(kc).z}get image(){return this.source.data}set image(t){this.source.data=t}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(t){return this.name=t.name,this.source=t.source,this.mipmaps=t.mipmaps.slice(0),this.mapping=t.mapping,this.channel=t.channel,this.wrapS=t.wrapS,this.wrapT=t.wrapT,this.magFilter=t.magFilter,this.minFilter=t.minFilter,this.anisotropy=t.anisotropy,this.format=t.format,this.internalFormat=t.internalFormat,this.type=t.type,this.normalized=t.normalized,this.offset.copy(t.offset),this.repeat.copy(t.repeat),this.center.copy(t.center),this.rotation=t.rotation,this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrix.copy(t.matrix),this.generateMipmaps=t.generateMipmaps,this.mipmapsAutoUpdate=t.mipmapsAutoUpdate,this.premultiplyAlpha=t.premultiplyAlpha,this.flipY=t.flipY,this.unpackAlignment=t.unpackAlignment,this.colorSpace=t.colorSpace,this.renderTarget=t.renderTarget,this.isRenderTargetTexture=t.isRenderTargetTexture,this.isPMREMTexture=t.isPMREMTexture,this.isArrayTexture=t.isArrayTexture,this.userData=JSON.parse(JSON.stringify(t.userData)),this.needsUpdate=!0,this}setValues(t){for(let e in t){let i=t[e];if(i===void 0){jt(`Texture.setValues(): parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){jt(`Texture.setValues(): property '${e}' does not exist.`);continue}s&&i&&s.isVector2&&i.isVector2||s&&i&&s.isVector3&&i.isVector3||s&&i&&s.isMatrix3&&i.isMatrix3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.textures[this.uuid]!==void 0)return t.textures[this.uuid];let i={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(t).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,mipmapsAutoUpdate:this.mipmapsAutoUpdate,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),e||(t.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(t){if(this.mapping!==Ph)return t;if(t.applyMatrix3(this.matrix),t.x<0||t.x>1)switch(this.wrapS){case tr:t.x=t.x-Math.floor(t.x);break;case oi:t.x=t.x<0?0:1;break;case La:Math.abs(Math.floor(t.x)%2)===1?t.x=Math.ceil(t.x)-t.x:t.x=t.x-Math.floor(t.x);break}if(t.y<0||t.y>1)switch(this.wrapT){case tr:t.y=t.y-Math.floor(t.y);break;case oi:t.y=t.y<0?0:1;break;case La:Math.abs(Math.floor(t.y)%2)===1?t.y=Math.ceil(t.y)-t.y:t.y=t.y-Math.floor(t.y);break}return this.flipY&&(t.y=1-t.y),t}set needsUpdate(t){t===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(t){t===!0&&this.pmremVersion++}};vn.DEFAULT_IMAGE=null;vn.DEFAULT_MAPPING=Ph;vn.DEFAULT_ANISOTROPY=1;var Kh=class Kh{constructor(t=0,e=0,i=0,s=1){this.x=t,this.y=e,this.z=i,this.w=s}get width(){return this.z}set width(t){this.z=t}get height(){return this.w}set height(t){this.w=t}set(t,e,i,s){return this.x=t,this.y=e,this.z=i,this.w=s,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this.w=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setW(t){return this.w=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;case 3:this.w=e;break;default:throw new Error("THREE.Vector4: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("THREE.Vector4: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this.w=t.w!==void 0?t.w:1,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this.w+=t.w,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this.w+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this.w=t.w+e.w,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this.w+=t.w*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this.w-=t.w,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this.w-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this.w=t.w-e.w,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this.w*=t.w,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this.w*=t,this}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=this.w,o=t.elements;return this.x=o[0]*e+o[4]*i+o[8]*s+o[12]*r,this.y=o[1]*e+o[5]*i+o[9]*s+o[13]*r,this.z=o[2]*e+o[6]*i+o[10]*s+o[14]*r,this.w=o[3]*e+o[7]*i+o[11]*s+o[15]*r,this}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this.w/=t.w,this}divideScalar(t){return this.multiplyScalar(1/t)}setAxisAngleFromQuaternion(t){this.w=2*Math.acos(t.w);let e=Math.sqrt(1-t.w*t.w);return e<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=t.x/e,this.y=t.y/e,this.z=t.z/e),this}setAxisAngleFromRotationMatrix(t){let e,i,s,r,l=t.elements,c=l[0],h=l[4],f=l[8],u=l[1],d=l[5],_=l[9],S=l[2],m=l[6],g=l[10];if(Math.abs(h-u)<.01&&Math.abs(f-S)<.01&&Math.abs(_-m)<.01){if(Math.abs(h+u)<.1&&Math.abs(f+S)<.1&&Math.abs(_+m)<.1&&Math.abs(c+d+g-3)<.1)return this.set(1,0,0,0),this;e=Math.PI;let w=(c+1)/2,M=(d+1)/2,C=(g+1)/2,T=(h+u)/4,p=(f+S)/4,v=(_+m)/4;return w>M&&w>C?w<.01?(i=0,s=.707106781,r=.707106781):(i=Math.sqrt(w),s=T/i,r=p/i):M>C?M<.01?(i=.707106781,s=0,r=.707106781):(s=Math.sqrt(M),i=T/s,r=v/s):C<.01?(i=.707106781,s=.707106781,r=0):(r=Math.sqrt(C),i=p/r,s=v/r),this.set(i,s,r,e),this}let x=Math.sqrt((m-_)*(m-_)+(f-S)*(f-S)+(u-h)*(u-h));return Math.abs(x)<.001&&(x=1),this.x=(m-_)/x,this.y=(f-S)/x,this.z=(u-h)/x,this.w=Math.acos((c+d+g-1)/2),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this.w=e[15],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this.w=Math.min(this.w,t.w),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this.w=Math.max(this.w,t.w),this}clamp(t,e){return this.x=_e(this.x,t.x,e.x),this.y=_e(this.y,t.y,e.y),this.z=_e(this.z,t.z,e.z),this.w=_e(this.w,t.w,e.w),this}clampScalar(t,e){return this.x=_e(this.x,t,e),this.y=_e(this.y,t,e),this.z=_e(this.z,t,e),this.w=_e(this.w,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(_e(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z+this.w*t.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this.w+=(t.w-this.w)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this.w=t.w+(e.w-t.w)*i,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z&&t.w===this.w}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this.w=t[e+3],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t[e+3]=this.w,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this.w=t.getW(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}};Kh.prototype.isVector4=!0;var He=Kh,Fa=class extends li{constructor(t=1,e=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:yn,depthBuffer:!0,stencilBuffer:!1,resolveColorBuffer:!0,resolveDepthBuffer:!0,resolveStencilBuffer:!0,storeMultisampledColorBuffer:!0,storeMultisampledDepthBuffer:!0,storeMultisampledStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1,useArrayDepthTexture:!1},i),this.isRenderTarget=!0,this.width=t,this.height=e,this.depth=i.depth,this.scissor=new He(0,0,t,e),this.scissorTest=!1,this.viewport=new He(0,0,t,e),this.textures=[];let s=i.count;for(let r=0;r<s;r++)this.textures[r]=new vn({width:t,height:e,depth:i.depth}),this.textures[r].isRenderTargetTexture=!0,this.textures[r].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveColorBuffer=i.resolveColorBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.storeMultisampledColorBuffer=i.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=i.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=i.storeMultisampledStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview,this.useArrayDepthTexture=i.useArrayDepthTexture}_setTextureOptions(t={}){let e={minFilter:yn,generateMipmaps:!1,flipY:!1,internalFormat:null};t.mapping!==void 0&&(e.mapping=t.mapping),t.wrapS!==void 0&&(e.wrapS=t.wrapS),t.wrapT!==void 0&&(e.wrapT=t.wrapT),t.wrapR!==void 0&&(e.wrapR=t.wrapR),t.magFilter!==void 0&&(e.magFilter=t.magFilter),t.minFilter!==void 0&&(e.minFilter=t.minFilter),t.format!==void 0&&(e.format=t.format),t.type!==void 0&&(e.type=t.type),t.anisotropy!==void 0&&(e.anisotropy=t.anisotropy),t.colorSpace!==void 0&&(e.colorSpace=t.colorSpace),t.flipY!==void 0&&(e.flipY=t.flipY),t.generateMipmaps!==void 0&&(e.generateMipmaps=t.generateMipmaps),t.mipmapsAutoUpdate!==void 0&&(e.mipmapsAutoUpdate=t.mipmapsAutoUpdate),t.internalFormat!==void 0&&(e.internalFormat=t.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(e)}get texture(){return this.textures[0]}set texture(t){this.textures[0]=t}set depthTexture(t){this._depthTexture!==null&&this._depthTexture.renderTarget===this&&(this._depthTexture.renderTarget=null),t!==null&&t.renderTarget===null&&(t.renderTarget=this),this._depthTexture=t}get depthTexture(){return this._depthTexture}setSize(t,e,i=1){if(this.width!==t||this.height!==e||this.depth!==i){this.width=t,this.height=e,this.depth=i;for(let s=0,r=this.textures.length;s<r;s++)this.textures[s].image.width=t,this.textures[s].image.height=e,this.textures[s].image.depth=i,this.textures[s].isData3DTexture!==!0&&(this.textures[s].isArrayTexture=this.textures[s].image.depth>1);this.dispose()}this.viewport.set(0,0,t,e),this.scissor.set(0,0,t,e)}clone(){return new this.constructor().copy(this)}copy(t){this.width=t.width,this.height=t.height,this.depth=t.depth,this.scissor.copy(t.scissor),this.scissorTest=t.scissorTest,this.viewport.copy(t.viewport),this.textures.length=0;for(let e=0,i=t.textures.length;e<i;e++){this.textures[e]=t.textures[e].clone(),this.textures[e].isRenderTargetTexture=!0,this.textures[e].renderTarget=this;let s=Object.assign({},t.textures[e].image);this.textures[e].source=new ir(s)}if(this.depthBuffer=t.depthBuffer,this.stencilBuffer=t.stencilBuffer,this.resolveColorBuffer=t.resolveColorBuffer,this.resolveDepthBuffer=t.resolveDepthBuffer,this.resolveStencilBuffer=t.resolveStencilBuffer,this.storeMultisampledColorBuffer=t.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=t.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=t.storeMultisampledStencilBuffer,t.depthTexture!==null)if(t.depthTexture.renderTarget===t){let e=t.depthTexture.clone();e.renderTarget=null,this.depthTexture=e}else this.depthTexture=t.depthTexture;else this.depthTexture=null;return this.samples=t.samples,this.multiview=t.multiview,this.useArrayDepthTexture=t.useArrayDepthTexture,this}dispose(){this.dispatchEvent({type:"dispose"})}},Rn=class extends Fa{constructor(t=1,e=1,i={}){super(t,e,i),this.isWebGLRenderTarget=!0}},Vr=class extends vn{constructor(t=null,e=1,i=1,s=1){super(null),this.isDataArrayTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=nn,this.minFilter=nn,this.wrapR=oi,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}addLayerUpdate(t){this.layerUpdates.add(t)}clearLayerUpdates(){this.layerUpdates.clear()}};var Oa=class extends vn{constructor(t=null,e=1,i=1,s=1){super(null),this.isData3DTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=nn,this.minFilter=nn,this.wrapR=oi,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}};var rl=class rl{constructor(t,e,i,s,r,o,a,l,c,h,f,u,d,_,S,m){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c,h,f,u,d,_,S,m)}set(t,e,i,s,r,o,a,l,c,h,f,u,d,_,S,m){let g=this.elements;return g[0]=t,g[4]=e,g[8]=i,g[12]=s,g[1]=r,g[5]=o,g[9]=a,g[13]=l,g[2]=c,g[6]=h,g[10]=f,g[14]=u,g[3]=d,g[7]=_,g[11]=S,g[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new rl().fromArray(this.elements)}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],e[9]=i[9],e[10]=i[10],e[11]=i[11],e[12]=i[12],e[13]=i[13],e[14]=i[14],e[15]=i[15],this}copyPosition(t){let e=this.elements,i=t.elements;return e[12]=i[12],e[13]=i[13],e[14]=i[14],this}setFromMatrix3(t){let e=t.elements;return this.set(e[0],e[3],e[6],0,e[1],e[4],e[7],0,e[2],e[5],e[8],0,0,0,0,1),this}extractBasis(t,e,i){return this.determinantAffine()===0?(t.set(1,0,0),e.set(0,1,0),i.set(0,0,1),this):(t.setFromMatrixColumn(this,0),e.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(t,e,i){return this.set(t.x,e.x,i.x,0,t.y,e.y,i.y,0,t.z,e.z,i.z,0,0,0,0,1),this}extractRotation(t){if(t.determinantAffine()===0)return this.identity();let e=this.elements,i=t.elements,s=1/ks.setFromMatrixColumn(t,0).length(),r=1/ks.setFromMatrixColumn(t,1).length(),o=1/ks.setFromMatrixColumn(t,2).length();return e[0]=i[0]*s,e[1]=i[1]*s,e[2]=i[2]*s,e[3]=0,e[4]=i[4]*r,e[5]=i[5]*r,e[6]=i[6]*r,e[7]=0,e[8]=i[8]*o,e[9]=i[9]*o,e[10]=i[10]*o,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromEuler(t){let e=this.elements,i=t.x,s=t.y,r=t.z,o=Math.cos(i),a=Math.sin(i),l=Math.cos(s),c=Math.sin(s),h=Math.cos(r),f=Math.sin(r);if(t.order==="XYZ"){let u=o*h,d=o*f,_=a*h,S=a*f;e[0]=l*h,e[4]=-l*f,e[8]=c,e[1]=d+_*c,e[5]=u-S*c,e[9]=-a*l,e[2]=S-u*c,e[6]=_+d*c,e[10]=o*l}else if(t.order==="YXZ"){let u=l*h,d=l*f,_=c*h,S=c*f;e[0]=u+S*a,e[4]=_*a-d,e[8]=o*c,e[1]=o*f,e[5]=o*h,e[9]=-a,e[2]=d*a-_,e[6]=S+u*a,e[10]=o*l}else if(t.order==="ZXY"){let u=l*h,d=l*f,_=c*h,S=c*f;e[0]=u-S*a,e[4]=-o*f,e[8]=_+d*a,e[1]=d+_*a,e[5]=o*h,e[9]=S-u*a,e[2]=-o*c,e[6]=a,e[10]=o*l}else if(t.order==="ZYX"){let u=o*h,d=o*f,_=a*h,S=a*f;e[0]=l*h,e[4]=_*c-d,e[8]=u*c+S,e[1]=l*f,e[5]=S*c+u,e[9]=d*c-_,e[2]=-c,e[6]=a*l,e[10]=o*l}else if(t.order==="YZX"){let u=o*l,d=o*c,_=a*l,S=a*c;e[0]=l*h,e[4]=S-u*f,e[8]=_*f+d,e[1]=f,e[5]=o*h,e[9]=-a*h,e[2]=-c*h,e[6]=d*f+_,e[10]=u-S*f}else if(t.order==="XZY"){let u=o*l,d=o*c,_=a*l,S=a*c;e[0]=l*h,e[4]=-f,e[8]=c*h,e[1]=u*f+S,e[5]=o*h,e[9]=d*f-_,e[2]=_*f-d,e[6]=a*h,e[10]=S*f+u}return e[3]=0,e[7]=0,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromQuaternion(t){return this.compose(nm,t,im)}lookAt(t,e,i){let s=this.elements;return Tn.subVectors(t,e),Tn.lengthSq()===0&&(Tn.z=1),Tn.normalize(),zi.crossVectors(i,Tn),zi.lengthSq()===0&&(Math.abs(i.z)===1?Tn.x+=1e-4:Tn.z+=1e-4,Tn.normalize(),zi.crossVectors(i,Tn)),zi.normalize(),ta.crossVectors(Tn,zi),s[0]=zi.x,s[4]=ta.x,s[8]=Tn.x,s[1]=zi.y,s[5]=ta.y,s[9]=Tn.y,s[2]=zi.z,s[6]=ta.z,s[10]=Tn.z,this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[4],l=i[8],c=i[12],h=i[1],f=i[5],u=i[9],d=i[13],_=i[2],S=i[6],m=i[10],g=i[14],x=i[3],w=i[7],M=i[11],C=i[15],T=s[0],p=s[4],v=s[8],A=s[12],E=s[1],R=s[5],O=s[9],H=s[13],N=s[2],D=s[6],U=s[10],I=s[14],k=s[3],V=s[7],K=s[11],at=s[15];return r[0]=o*T+a*E+l*N+c*k,r[4]=o*p+a*R+l*D+c*V,r[8]=o*v+a*O+l*U+c*K,r[12]=o*A+a*H+l*I+c*at,r[1]=h*T+f*E+u*N+d*k,r[5]=h*p+f*R+u*D+d*V,r[9]=h*v+f*O+u*U+d*K,r[13]=h*A+f*H+u*I+d*at,r[2]=_*T+S*E+m*N+g*k,r[6]=_*p+S*R+m*D+g*V,r[10]=_*v+S*O+m*U+g*K,r[14]=_*A+S*H+m*I+g*at,r[3]=x*T+w*E+M*N+C*k,r[7]=x*p+w*R+M*D+C*V,r[11]=x*v+w*O+M*U+C*K,r[15]=x*A+w*H+M*I+C*at,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[4]*=t,e[8]*=t,e[12]*=t,e[1]*=t,e[5]*=t,e[9]*=t,e[13]*=t,e[2]*=t,e[6]*=t,e[10]*=t,e[14]*=t,e[3]*=t,e[7]*=t,e[11]*=t,e[15]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[12],o=t[1],a=t[5],l=t[9],c=t[13],h=t[2],f=t[6],u=t[10],d=t[14],_=t[3],S=t[7],m=t[11],g=t[15],x=l*d-c*u,w=a*d-c*f,M=a*u-l*f,C=o*d-c*h,T=o*u-l*h,p=o*f-a*h;return e*(S*x-m*w+g*M)-i*(_*x-m*C+g*T)+s*(_*w-S*C+g*p)-r*(_*M-S*T+m*p)}determinantAffine(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[1],o=t[5],a=t[9],l=t[2],c=t[6],h=t[10];return e*(o*h-a*c)-i*(r*h-a*l)+s*(r*c-o*l)}transpose(){let t=this.elements,e;return e=t[1],t[1]=t[4],t[4]=e,e=t[2],t[2]=t[8],t[8]=e,e=t[6],t[6]=t[9],t[9]=e,e=t[3],t[3]=t[12],t[12]=e,e=t[7],t[7]=t[13],t[13]=e,e=t[11],t[11]=t[14],t[14]=e,this}setPosition(t,e,i){let s=this.elements;return t.isVector3?(s[12]=t.x,s[13]=t.y,s[14]=t.z):(s[12]=t,s[13]=e,s[14]=i),this}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],f=t[9],u=t[10],d=t[11],_=t[12],S=t[13],m=t[14],g=t[15],x=e*a-i*o,w=e*l-s*o,M=e*c-r*o,C=i*l-s*a,T=i*c-r*a,p=s*c-r*l,v=h*S-f*_,A=h*m-u*_,E=h*g-d*_,R=f*m-u*S,O=f*g-d*S,H=u*g-d*m,N=x*H-w*O+M*R+C*E-T*A+p*v;if(N===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let D=1/N;return t[0]=(a*H-l*O+c*R)*D,t[1]=(s*O-i*H-r*R)*D,t[2]=(S*p-m*T+g*C)*D,t[3]=(u*T-f*p-d*C)*D,t[4]=(l*E-o*H-c*A)*D,t[5]=(e*H-s*E+r*A)*D,t[6]=(m*M-_*p-g*w)*D,t[7]=(h*p-u*M+d*w)*D,t[8]=(o*O-a*E+c*v)*D,t[9]=(i*E-e*O-r*v)*D,t[10]=(_*T-S*M+g*x)*D,t[11]=(f*M-h*T-d*x)*D,t[12]=(a*A-o*R-l*v)*D,t[13]=(e*R-i*A+s*v)*D,t[14]=(S*w-_*C-m*x)*D,t[15]=(h*C-f*w+u*x)*D,this}scale(t){let e=this.elements,i=t.x,s=t.y,r=t.z;return e[0]*=i,e[4]*=s,e[8]*=r,e[1]*=i,e[5]*=s,e[9]*=r,e[2]*=i,e[6]*=s,e[10]*=r,e[3]*=i,e[7]*=s,e[11]*=r,this}getMaxScaleOnAxis(){let t=this.elements,e=t[0]*t[0]+t[1]*t[1]+t[2]*t[2],i=t[4]*t[4]+t[5]*t[5]+t[6]*t[6],s=t[8]*t[8]+t[9]*t[9]+t[10]*t[10];return Math.sqrt(Math.max(e,i,s))}makeTranslation(t,e,i){return t.isVector3?this.set(1,0,0,t.x,0,1,0,t.y,0,0,1,t.z,0,0,0,1):this.set(1,0,0,t,0,1,0,e,0,0,1,i,0,0,0,1),this}makeRotationX(t){let e=Math.cos(t),i=Math.sin(t);return this.set(1,0,0,0,0,e,-i,0,0,i,e,0,0,0,0,1),this}makeRotationY(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,0,i,0,0,1,0,0,-i,0,e,0,0,0,0,1),this}makeRotationZ(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,0,i,e,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(t,e){let i=Math.cos(e),s=Math.sin(e),r=1-i,o=t.x,a=t.y,l=t.z,c=r*o,h=r*a;return this.set(c*o+i,c*a-s*l,c*l+s*a,0,c*a+s*l,h*a+i,h*l-s*o,0,c*l-s*a,h*l+s*o,r*l*l+i,0,0,0,0,1),this}makeScale(t,e,i){return this.set(t,0,0,0,0,e,0,0,0,0,i,0,0,0,0,1),this}makeShear(t,e,i,s,r,o){return this.set(1,i,r,0,t,1,o,0,e,s,1,0,0,0,0,1),this}compose(t,e,i){let s=this.elements,r=e._x,o=e._y,a=e._z,l=e._w,c=r+r,h=o+o,f=a+a,u=r*c,d=r*h,_=r*f,S=o*h,m=o*f,g=a*f,x=l*c,w=l*h,M=l*f,C=i.x,T=i.y,p=i.z;return s[0]=(1-(S+g))*C,s[1]=(d+M)*C,s[2]=(_-w)*C,s[3]=0,s[4]=(d-M)*T,s[5]=(1-(u+g))*T,s[6]=(m+x)*T,s[7]=0,s[8]=(_+w)*p,s[9]=(m-x)*p,s[10]=(1-(u+S))*p,s[11]=0,s[12]=t.x,s[13]=t.y,s[14]=t.z,s[15]=1,this}decompose(t,e,i){let s=this.elements;t.x=s[12],t.y=s[13],t.z=s[14];let r=this.determinantAffine();if(r===0)return i.set(1,1,1),e.identity(),this;let o=ks.set(s[0],s[1],s[2]).length(),a=ks.set(s[4],s[5],s[6]).length(),l=ks.set(s[8],s[9],s[10]).length();r<0&&(o=-o),Wn.copy(this);let c=1/o,h=1/a,f=1/l;return Wn.elements[0]*=c,Wn.elements[1]*=c,Wn.elements[2]*=c,Wn.elements[4]*=h,Wn.elements[5]*=h,Wn.elements[6]*=h,Wn.elements[8]*=f,Wn.elements[9]*=f,Wn.elements[10]*=f,e.setFromRotationMatrix(Wn),i.x=o,i.y=a,i.z=l,this}makePerspective(t,e,i,s,r,o,a=Bn,l=!1){let c=this.elements,h=2*r/(e-t),f=2*r/(i-s),u=(e+t)/(e-t),d=(i+s)/(i-s),_,S;if(l)_=r/(o-r),S=o*r/(o-r);else if(a===Bn)_=-(o+r)/(o-r),S=-2*o*r/(o-r);else if(a===er)_=-o/(o-r),S=-o*r/(o-r);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=u,c[12]=0,c[1]=0,c[5]=f,c[9]=d,c[13]=0,c[2]=0,c[6]=0,c[10]=_,c[14]=S,c[3]=0,c[7]=0,c[11]=-1,c[15]=0,this}makeOrthographic(t,e,i,s,r,o,a=Bn,l=!1){let c=this.elements,h=2/(e-t),f=2/(i-s),u=-(e+t)/(e-t),d=-(i+s)/(i-s),_,S;if(l)_=1/(o-r),S=o/(o-r);else if(a===Bn)_=-2/(o-r),S=-(o+r)/(o-r);else if(a===er)_=-1/(o-r),S=-r/(o-r);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=0,c[12]=u,c[1]=0,c[5]=f,c[9]=0,c[13]=d,c[2]=0,c[6]=0,c[10]=_,c[14]=S,c[3]=0,c[7]=0,c[11]=0,c[15]=1,this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<16;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<16;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t[e+9]=i[9],t[e+10]=i[10],t[e+11]=i[11],t[e+12]=i[12],t[e+13]=i[13],t[e+14]=i[14],t[e+15]=i[15],t}};rl.prototype.isMatrix4=!0;var De=rl,ks=new W,Wn=new De,nm=new W(0,0,0),im=new W(1,1,1),zi=new W,ta=new W,Tn=new W,Yu=new De,$u=new bn,kn=class n{constructor(t=0,e=0,i=0,s=n.DEFAULT_ORDER){this.isEuler=!0,this._x=t,this._y=e,this._z=i,this._order=s}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get order(){return this._order}set order(t){this._order=t,this._onChangeCallback()}set(t,e,i,s=this._order){return this._x=t,this._y=e,this._z=i,this._order=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(t){return this._x=t._x,this._y=t._y,this._z=t._z,this._order=t._order,this._onChangeCallback(),this}setFromRotationMatrix(t,e=this._order,i=!0){let s=t.elements,r=s[0],o=s[4],a=s[8],l=s[1],c=s[5],h=s[9],f=s[2],u=s[6],d=s[10];switch(e){case"XYZ":this._y=Math.asin(_e(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-h,d),this._z=Math.atan2(-o,r)):(this._x=Math.atan2(u,c),this._z=0);break;case"YXZ":this._x=Math.asin(-_e(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(a,d),this._z=Math.atan2(l,c)):(this._y=Math.atan2(-f,r),this._z=0);break;case"ZXY":this._x=Math.asin(_e(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(-f,d),this._z=Math.atan2(-o,c)):(this._y=0,this._z=Math.atan2(l,r));break;case"ZYX":this._y=Math.asin(-_e(f,-1,1)),Math.abs(f)<.9999999?(this._x=Math.atan2(u,d),this._z=Math.atan2(l,r)):(this._x=0,this._z=Math.atan2(-o,c));break;case"YZX":this._z=Math.asin(_e(l,-1,1)),Math.abs(l)<.9999999?(this._x=Math.atan2(-h,c),this._y=Math.atan2(-f,r)):(this._x=0,this._y=Math.atan2(a,d));break;case"XZY":this._z=Math.asin(-_e(o,-1,1)),Math.abs(o)<.9999999?(this._x=Math.atan2(u,c),this._y=Math.atan2(a,r)):(this._x=Math.atan2(-h,d),this._y=0);break;default:jt("Euler: .setFromRotationMatrix() encountered an unknown order: "+e)}return this._order=e,i===!0&&this._onChangeCallback(),this}setFromQuaternion(t,e,i){return Yu.makeRotationFromQuaternion(t),this.setFromRotationMatrix(Yu,e,i)}setFromVector3(t,e=this._order){return this.set(t.x,t.y,t.z,e)}reorder(t){return $u.setFromEuler(this),this.setFromQuaternion($u,t)}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._order===this._order}fromArray(t){return this._x=t[0],this._y=t[1],this._z=t[2],t[3]!==void 0&&(this._order=t[3]),this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._order,t}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};kn.DEFAULT_ORDER="XYZ";var sr=class{constructor(){this.mask=1}set(t){this.mask=(1<<t|0)>>>0}enable(t){this.mask|=1<<t|0}enableAll(){this.mask=-1}toggle(t){this.mask^=1<<t|0}disable(t){this.mask&=~(1<<t|0)}disableAll(){this.mask=0}test(t){return(this.mask&t.mask)!==0}isEnabled(t){return(this.mask&(1<<t|0))!==0}},sm=0,Zu=new W,zs=new bn,yi=new De,ea=new W,Pr=new W,rm=new W,om=new bn,Ju=new W(1,0,0),Ku=new W(0,1,0),Qu=new W(0,0,1),ju={type:"added"},am={type:"removed"},Hs={type:"childadded",child:null},zc={type:"childremoved",child:null},Je=class n extends li{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:sm++}),this.uuid=pr(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let t=new W,e=new kn,i=new bn,s=new W(1,1,1);function r(){i.setFromEuler(e,!1)}function o(){e.setFromQuaternion(i,void 0,!1)}e._onChange(r),i._onChange(o),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:t},rotation:{configurable:!0,enumerable:!0,value:e},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:s},modelViewMatrix:{value:new De},normalMatrix:{value:new oe}}),this.matrix=new De,this.matrixWorld=new De,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new sr,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(t){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(t),this.matrix.decompose(this.position,this.quaternion,this.scale),this.pivot!==null&&this.position.copy(this.pivot).applyMatrix4(this.matrix).sub(this.pivot)}applyQuaternion(t){return this.quaternion.premultiply(t),this}setRotationFromAxisAngle(t,e){this.quaternion.setFromAxisAngle(t,e)}setRotationFromEuler(t){this.quaternion.setFromEuler(t,!0)}setRotationFromMatrix(t){this.quaternion.setFromRotationMatrix(t)}setRotationFromQuaternion(t){this.quaternion.copy(t)}rotateOnAxis(t,e){return zs.setFromAxisAngle(t,e),this.quaternion.multiply(zs),this}rotateOnWorldAxis(t,e){return zs.setFromAxisAngle(t,e),this.quaternion.premultiply(zs),this}rotateX(t){return this.rotateOnAxis(Ju,t)}rotateY(t){return this.rotateOnAxis(Ku,t)}rotateZ(t){return this.rotateOnAxis(Qu,t)}translateOnAxis(t,e){return Zu.copy(t).applyQuaternion(this.quaternion),this.position.add(Zu.multiplyScalar(e)),this}translateX(t){return this.translateOnAxis(Ju,t)}translateY(t){return this.translateOnAxis(Ku,t)}translateZ(t){return this.translateOnAxis(Qu,t)}localToWorld(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(this.matrixWorld)}worldToLocal(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(yi.copy(this.matrixWorld).invert())}lookAt(t,e,i){t.isVector3?ea.copy(t):ea.set(t,e,i);let s=this.parent;this.updateWorldMatrix(!0,!1),Pr.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?yi.lookAt(Pr,ea,this.up):yi.lookAt(ea,Pr,this.up),this.quaternion.setFromRotationMatrix(yi),s&&(yi.extractRotation(s.matrixWorld),zs.setFromRotationMatrix(yi),this.quaternion.premultiply(zs.invert()))}add(t){if(arguments.length>1){for(let e=0;e<arguments.length;e++)this.add(arguments[e]);return this}return t===this?(ne("Object3D.add: object can't be added as a child of itself.",t),this):(t&&t.isObject3D?(t.removeFromParent(),t.parent=this,this.children.push(t),t.dispatchEvent(ju),Hs.child=t,this.dispatchEvent(Hs),Hs.child=null):ne("Object3D.add: object not an instance of THREE.Object3D.",t),this)}remove(t){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let e=this.children.indexOf(t);return e!==-1&&(t.parent=null,this.children.splice(e,1),t.dispatchEvent(am),zc.child=t,this.dispatchEvent(zc),zc.child=null),this}removeFromParent(){let t=this.parent;return t!==null&&t.remove(this),this}clear(){return this.remove(...this.children)}attach(t){return this.updateWorldMatrix(!0,!1),yi.copy(this.matrixWorld).invert(),t.parent!==null&&(t.parent.updateWorldMatrix(!0,!1),yi.multiply(t.parent.matrixWorld)),t.applyMatrix4(yi),t.removeFromParent(),t.parent=this,this.children.push(t),t.updateWorldMatrix(!1,!0),t.dispatchEvent(ju),Hs.child=t,this.dispatchEvent(Hs),Hs.child=null,this}getObjectById(t){return this.getObjectByProperty("id",t)}getObjectByName(t){return this.getObjectByProperty("name",t)}getObjectByProperty(t,e){if(this[t]===e)return this;for(let i=0,s=this.children.length;i<s;i++){let o=this.children[i].getObjectByProperty(t,e);if(o!==void 0)return o}}getObjectsByProperty(t,e,i=[]){this[t]===e&&i.push(this);let s=this.children;for(let r=0,o=s.length;r<o;r++)s[r].getObjectsByProperty(t,e,i);return i}getWorldPosition(t){return this.updateWorldMatrix(!0,!1),t.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Pr,t,rm),t}getWorldScale(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Pr,om,t),t}getWorldDirection(t){this.updateWorldMatrix(!0,!1);let e=this.matrixWorld.elements;return t.set(e[8],e[9],e[10]).normalize()}raycast(){}intersectsFrustum(){return!0}traverse(t){t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverse(t)}traverseVisible(t){if(this.visible===!1)return;t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverseVisible(t)}traverseAncestors(t){let e=this.parent;e!==null&&(t(e),e.traverseAncestors(t))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let t=this.pivot;if(t!==null){let e=t.x,i=t.y,s=t.z,r=this.matrix.elements;r[12]+=e-r[0]*e-r[4]*i-r[8]*s,r[13]+=i-r[1]*e-r[5]*i-r[9]*s,r[14]+=s-r[2]*e-r[6]*i-r[10]*s}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(t){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||t)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,t=!0);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].updateMatrixWorld(t)}updateWorldMatrix(t,e,i=!1){let s=this.parent;if(t===!0&&s!==null&&s.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||i)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,i=!0),e===!0){let r=this.children;for(let o=0,a=r.length;o<a;o++)r[o].updateWorldMatrix(!1,!0,i)}}toJSON(t){let e=t===void 0||typeof t=="string",i={};e&&(t={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let s={};s.uuid=this.uuid,s.type=this.type,s.name=this.name,s.castShadow=this.castShadow,s.receiveShadow=this.receiveShadow,s.visible=this.visible,s.frustumCulled=this.frustumCulled,s.renderOrder=this.renderOrder,s.static=this.static,s.matrixAutoUpdate=this.matrixAutoUpdate,Object.keys(this.userData).length>0&&(s.userData=this.userData),s.layers=this.layers.mask,s.matrix=this.matrix.toArray(),s.up=this.up.toArray(),this.pivot!==null&&(s.pivot=this.pivot.toArray()),this.morphTargetDictionary!==void 0&&(s.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(s.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(s.type="InstancedMesh",s.count=this.count,s.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(s.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(s.type="BatchedMesh",s.perObjectFrustumCulled=this.perObjectFrustumCulled,s.sortObjects=this.sortObjects,s.drawRanges=this._drawRanges,s.reservedRanges=this._reservedRanges,s.geometryInfo=this._geometryInfo.map(a=>({...a,boundingBox:a.boundingBox?a.boundingBox.toJSON():void 0,boundingSphere:a.boundingSphere?a.boundingSphere.toJSON():void 0})),s.instanceInfo=this._instanceInfo.map(a=>({...a})),s.availableInstanceIds=this._availableInstanceIds.slice(),s.availableGeometryIds=this._availableGeometryIds.slice(),s.nextIndexStart=this._nextIndexStart,s.nextVertexStart=this._nextVertexStart,s.geometryCount=this._geometryCount,s.maxInstanceCount=this._maxInstanceCount,s.maxVertexCount=this._maxVertexCount,s.maxIndexCount=this._maxIndexCount,s.geometryInitialized=this._geometryInitialized,s.matricesTexture=this._matricesTexture.toJSON(t),s.indirectTexture=this._indirectTexture.toJSON(t),this._colorsTexture!==null&&(s.colorsTexture=this._colorsTexture.toJSON(t)),this.boundingSphere!==null&&(s.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(s.boundingBox=this.boundingBox.toJSON()));function r(a,l){return a[l.uuid]===void 0&&(a[l.uuid]=l.toJSON(t)),l.uuid}if(this.isScene)this.background&&(this.background.isColor?s.background=this.background.toJSON():this.background.isTexture&&(s.background=this.background.toJSON(t).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(s.environment=this.environment.toJSON(t).uuid);else if(this.isMesh||this.isLine||this.isPoints){s.geometry=r(t.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let l=a.shapes;if(Array.isArray(l))for(let c=0,h=l.length;c<h;c++){let f=l[c];r(t.shapes,f)}else r(t.shapes,l)}}if(this.isSkinnedMesh&&(s.bindMode=this.bindMode,s.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(r(t.skeletons,this.skeleton),s.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let l=0,c=this.material.length;l<c;l++)a.push(r(t.materials,this.material[l]));s.material=a}else s.material=r(t.materials,this.material);if(this.children.length>0){s.children=[];for(let a=0;a<this.children.length;a++)s.children.push(this.children[a].toJSON(t).object)}if(this.animations.length>0){s.animations=[];for(let a=0;a<this.animations.length;a++){let l=this.animations[a];s.animations.push(r(t.animations,l))}}if(e){let a=o(t.geometries),l=o(t.materials),c=o(t.textures),h=o(t.images),f=o(t.shapes),u=o(t.skeletons),d=o(t.animations),_=o(t.nodes);a.length>0&&(i.geometries=a),l.length>0&&(i.materials=l),c.length>0&&(i.textures=c),h.length>0&&(i.images=h),f.length>0&&(i.shapes=f),u.length>0&&(i.skeletons=u),d.length>0&&(i.animations=d),_.length>0&&(i.nodes=_)}return i.object=s,i;function o(a){let l=[];for(let c in a){let h=a[c];delete h.metadata,l.push(h)}return l}}clone(t){return new this.constructor().copy(this,t)}copy(t,e=!0){if(this.name=t.name,this.up.copy(t.up),this.position.copy(t.position),this.rotation.order=t.rotation.order,this.quaternion.copy(t.quaternion),this.scale.copy(t.scale),this.pivot=t.pivot!==null?t.pivot.clone():null,this.matrix.copy(t.matrix),this.matrixWorld.copy(t.matrixWorld),this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrixWorldAutoUpdate=t.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=t.matrixWorldNeedsUpdate,this.layers.mask=t.layers.mask,this.visible=t.visible,this.castShadow=t.castShadow,this.receiveShadow=t.receiveShadow,this.frustumCulled=t.frustumCulled,this.renderOrder=t.renderOrder,this.static=t.static,this.animations=t.animations.slice(),this.userData=JSON.parse(JSON.stringify(t.userData)),e===!0)for(let i=0;i<t.children.length;i++){let s=t.children[i];this.add(s.clone())}return this}dispose(){this.dispatchEvent({type:"dispose"})}};Je.DEFAULT_UP=new W(0,1,0);Je.DEFAULT_MATRIX_AUTO_UPDATE=!0;Je.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var wi=class extends Je{constructor(){super(),this.isGroup=!0,this.type="Group"}},lm={type:"move"},rr=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new wi,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new wi,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new W,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new W),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new wi,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new W,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new W,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(t){return this._targetRay!==null&&this._targetRay.dispatchEvent(t),this._grip!==null&&this._grip.dispatchEvent(t),this._hand!==null&&this._hand.dispatchEvent(t),this}connect(t){if(t&&t.hand){let e=this._hand;if(e)for(let i of t.hand.values())this._getHandJoint(e,i)}return this.dispatchEvent({type:"connected",data:t}),this}disconnect(t){return this.dispatchEvent({type:"disconnected",data:t}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(t,e,i){let s=null,r=null,o=null,a=this._targetRay,l=this._grip,c=this._hand;if(t&&e.session.visibilityState!=="visible-blurred"){if(c&&t.hand){o=!0;for(let S of t.hand.values()){let m=e.getJointPose(S,i),g=this._getHandJoint(c,S);m!==null&&(g.matrix.fromArray(m.transform.matrix),g.matrix.decompose(g.position,g.quaternion,g.scale),g.matrixWorldNeedsUpdate=!0,g.jointRadius=m.radius),g.visible=m!==null}let h=c.joints["index-finger-tip"],f=c.joints["thumb-tip"],u=h.position.distanceTo(f.position),d=.02,_=.005;c.inputState.pinching&&u>d+_?(c.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:t.handedness,target:this})):!c.inputState.pinching&&u<=d-_&&(c.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:t.handedness,target:this}))}else l!==null&&t.gripSpace&&(r=e.getPose(t.gripSpace,i),r!==null&&(l.matrix.fromArray(r.transform.matrix),l.matrix.decompose(l.position,l.quaternion,l.scale),l.matrixWorldNeedsUpdate=!0,r.linearVelocity?(l.hasLinearVelocity=!0,l.linearVelocity.copy(r.linearVelocity)):l.hasLinearVelocity=!1,r.angularVelocity?(l.hasAngularVelocity=!0,l.angularVelocity.copy(r.angularVelocity)):l.hasAngularVelocity=!1,l.eventsEnabled&&l.dispatchEvent({type:"gripUpdated",data:t,target:this})));a!==null&&(s=e.getPose(t.targetRaySpace,i),s===null&&r!==null&&(s=r),s!==null&&(a.matrix.fromArray(s.transform.matrix),a.matrix.decompose(a.position,a.quaternion,a.scale),a.matrixWorldNeedsUpdate=!0,s.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(s.linearVelocity)):a.hasLinearVelocity=!1,s.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(s.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(lm)))}return a!==null&&(a.visible=s!==null),l!==null&&(l.visible=r!==null),c!==null&&(c.visible=o!==null),this}_getHandJoint(t,e){if(t.joints[e.jointName]===void 0){let i=new wi;i.matrixAutoUpdate=!1,i.visible=!1,t.joints[e.jointName]=i,t.add(i)}return t.joints[e.jointName]}},ad={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},Hi={h:0,s:0,l:0},na={h:0,s:0,l:0};function Hc(n,t,e){return e<0&&(e+=1),e>1&&(e-=1),e<1/6?n+(t-n)*6*e:e<1/2?t:e<2/3?n+(t-n)*6*(2/3-e):n}var ce=class{constructor(t,e,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(t,e,i)}set(t,e,i){if(e===void 0&&i===void 0){let s=t;s&&s.isColor?this.copy(s):typeof s=="number"?this.setHex(s):typeof s=="string"&&this.setStyle(s)}else this.setRGB(t,e,i);return this}setScalar(t){return this.r=t,this.g=t,this.b=t,this}setHex(t,e=xn){return t=Math.floor(t),this.r=(t>>16&255)/255,this.g=(t>>8&255)/255,this.b=(t&255)/255,be.colorSpaceToWorking(this,e),this}setRGB(t,e,i,s=be.workingColorSpace){return this.r=t,this.g=e,this.b=i,be.colorSpaceToWorking(this,s),this}setHSL(t,e,i,s=be.workingColorSpace){if(t=Jp(t,1),e=_e(e,0,1),i=_e(i,0,1),e===0)this.r=this.g=this.b=i;else{let r=i<=.5?i*(1+e):i+e-i*e,o=2*i-r;this.r=Hc(o,r,t+1/3),this.g=Hc(o,r,t),this.b=Hc(o,r,t-1/3)}return be.colorSpaceToWorking(this,s),this}setStyle(t,e=xn){function i(r){r!==void 0&&parseFloat(r)<1&&jt("Color: Alpha component of "+t+" will be ignored.")}let s;if(s=/^(\w+)\(([^\)]*)\)/.exec(t)){let r,o=s[1],a=s[2];switch(o){case"rgb":case"rgba":if(r=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(255,parseInt(r[1],10))/255,Math.min(255,parseInt(r[2],10))/255,Math.min(255,parseInt(r[3],10))/255,e);if(r=/^\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(100,parseFloat(r[1]))/100,Math.min(100,parseFloat(r[2]))/100,Math.min(100,parseFloat(r[3]))/100,e);break;case"hsl":case"hsla":if(r=/^\s*([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setHSL(parseFloat(r[1])/360,parseFloat(r[2])/100,parseFloat(r[3])/100,e);break;default:jt("Color: Unknown color model "+t)}}else if(s=/^\#([A-Fa-f\d]+)$/.exec(t)){let r=s[1],o=r.length;if(o===3)return this.setRGB(parseInt(r.charAt(0),16)/15,parseInt(r.charAt(1),16)/15,parseInt(r.charAt(2),16)/15,e);if(o===6)return this.setHex(parseInt(r,16),e);jt("Color: Invalid hex color "+t)}else if(t&&t.length>0)return this.setColorName(t,e);return this}setColorName(t,e=xn){let i=ad[t.toLowerCase()];return i!==void 0?this.setHex(i,e):jt("Color: Unknown color "+t),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(t){return this.r=t.r,this.g=t.g,this.b=t.b,this}copySRGBToLinear(t){return this.r=Ti(t.r),this.g=Ti(t.g),this.b=Ti(t.b),this}copyLinearToSRGB(t){return this.r=Qs(t.r),this.g=Qs(t.g),this.b=Qs(t.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(t=xn){return be.workingToColorSpace(pn.copy(this),t),Math.round(_e(pn.r*255,0,255))*65536+Math.round(_e(pn.g*255,0,255))*256+Math.round(_e(pn.b*255,0,255))}getHexString(t=xn){return("000000"+this.getHex(t).toString(16)).slice(-6)}getHSL(t,e=be.workingColorSpace){be.workingToColorSpace(pn.copy(this),e);let i=pn.r,s=pn.g,r=pn.b,o=Math.max(i,s,r),a=Math.min(i,s,r),l,c,h=(a+o)/2;if(a===o)l=0,c=0;else{let f=o-a;switch(c=h<=.5?f/(o+a):f/(2-o-a),o){case i:l=(s-r)/f+(s<r?6:0);break;case s:l=(r-i)/f+2;break;case r:l=(i-s)/f+4;break}l/=6}return t.h=l,t.s=c,t.l=h,t}getRGB(t,e=be.workingColorSpace){return be.workingToColorSpace(pn.copy(this),e),t.r=pn.r,t.g=pn.g,t.b=pn.b,t}getStyle(t=xn){be.workingToColorSpace(pn.copy(this),t);let e=pn.r,i=pn.g,s=pn.b;return t!==xn?`color(${t} ${e.toFixed(3)} ${i.toFixed(3)} ${s.toFixed(3)})`:`rgb(${Math.round(e*255)},${Math.round(i*255)},${Math.round(s*255)})`}offsetHSL(t,e,i){return this.getHSL(Hi),this.setHSL(Hi.h+t,Hi.s+e,Hi.l+i)}add(t){return this.r+=t.r,this.g+=t.g,this.b+=t.b,this}addColors(t,e){return this.r=t.r+e.r,this.g=t.g+e.g,this.b=t.b+e.b,this}addScalar(t){return this.r+=t,this.g+=t,this.b+=t,this}sub(t){return this.r=Math.max(0,this.r-t.r),this.g=Math.max(0,this.g-t.g),this.b=Math.max(0,this.b-t.b),this}multiply(t){return this.r*=t.r,this.g*=t.g,this.b*=t.b,this}multiplyScalar(t){return this.r*=t,this.g*=t,this.b*=t,this}lerp(t,e){return this.r+=(t.r-this.r)*e,this.g+=(t.g-this.g)*e,this.b+=(t.b-this.b)*e,this}lerpColors(t,e,i){return this.r=t.r+(e.r-t.r)*i,this.g=t.g+(e.g-t.g)*i,this.b=t.b+(e.b-t.b)*i,this}lerpHSL(t,e){this.getHSL(Hi),t.getHSL(na);let i=Uc(Hi.h,na.h,e),s=Uc(Hi.s,na.s,e),r=Uc(Hi.l,na.l,e);return this.setHSL(i,s,r),this}setFromVector3(t){return this.r=t.x,this.g=t.y,this.b=t.z,this}applyMatrix3(t){let e=this.r,i=this.g,s=this.b,r=t.elements;return this.r=r[0]*e+r[3]*i+r[6]*s,this.g=r[1]*e+r[4]*i+r[7]*s,this.b=r[2]*e+r[5]*i+r[8]*s,this}equals(t){return t.r===this.r&&t.g===this.g&&t.b===this.b}fromArray(t,e=0){return this.r=t[e],this.g=t[e+1],this.b=t[e+2],this}toArray(t=[],e=0){return t[e]=this.r,t[e+1]=this.g,t[e+2]=this.b,t}fromBufferAttribute(t,e){return this.r=t.getX(e),this.g=t.getY(e),this.b=t.getZ(e),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},pn=new ce;ce.NAMES=ad;var ys=class extends Je{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new kn,this.environmentIntensity=1,this.environmentRotation=new kn,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(t,e){return super.copy(t,e),this.background=t.background!==null?t.background.clone():null,this.environment=t.environment!==null?t.environment.clone():null,this.fog=t.fog!==null?t.fog.clone():null,this.backgroundBlurriness=t.backgroundBlurriness,this.backgroundIntensity=t.backgroundIntensity,this.backgroundRotation.copy(t.backgroundRotation),this.environmentIntensity=t.environmentIntensity,this.environmentRotation.copy(t.environmentRotation),this.overrideMaterial=t.overrideMaterial!==null?t.overrideMaterial.clone():null,this.matrixAutoUpdate=t.matrixAutoUpdate,this}toJSON(t){let e=super.toJSON(t);return this.fog!==null&&(e.object.fog=this.fog.toJSON()),e.object.backgroundBlurriness=this.backgroundBlurriness,e.object.backgroundIntensity=this.backgroundIntensity,e.object.backgroundRotation=this.backgroundRotation.toArray(),e.object.environmentIntensity=this.environmentIntensity,e.object.environmentRotation=this.environmentRotation.toArray(),e}},Xn=new W,vi=new W,Gc=new W,Mi=new W,Gs=new W,Vs=new W,tf=new W,Vc=new W,Wc=new W,Xc=new W,qc=new He,Yc=new He,$c=new He,Xi=class n{constructor(t=new W,e=new W,i=new W){this.a=t,this.b=e,this.c=i}static getNormal(t,e,i,s){s.subVectors(i,e),Xn.subVectors(t,e),s.cross(Xn);let r=s.lengthSq();return r>0?s.multiplyScalar(1/Math.sqrt(r)):s.set(0,0,0)}static getBarycoord(t,e,i,s,r){Xn.subVectors(s,e),vi.subVectors(i,e),Gc.subVectors(t,e);let o=Xn.dot(Xn),a=Xn.dot(vi),l=Xn.dot(Gc),c=vi.dot(vi),h=vi.dot(Gc),f=o*c-a*a;if(f===0)return r.set(0,0,0),null;let u=1/f,d=(c*l-a*h)*u,_=(o*h-a*l)*u;return r.set(1-d-_,_,d)}static containsPoint(t,e,i,s){return this.getBarycoord(t,e,i,s,Mi)===null?!1:Mi.x>=0&&Mi.y>=0&&Mi.x+Mi.y<=1}static getInterpolation(t,e,i,s,r,o,a,l){return this.getBarycoord(t,e,i,s,Mi)===null?(l.x=0,l.y=0,"z"in l&&(l.z=0),"w"in l&&(l.w=0),null):(l.setScalar(0),l.addScaledVector(r,Mi.x),l.addScaledVector(o,Mi.y),l.addScaledVector(a,Mi.z),l)}static getInterpolatedAttribute(t,e,i,s,r,o){return qc.setScalar(0),Yc.setScalar(0),$c.setScalar(0),qc.fromBufferAttribute(t,e),Yc.fromBufferAttribute(t,i),$c.fromBufferAttribute(t,s),o.setScalar(0),o.addScaledVector(qc,r.x),o.addScaledVector(Yc,r.y),o.addScaledVector($c,r.z),o}static isFrontFacing(t,e,i,s){return Xn.subVectors(i,e),vi.subVectors(t,e),Xn.cross(vi).dot(s)<0}set(t,e,i){return this.a.copy(t),this.b.copy(e),this.c.copy(i),this}setFromPointsAndIndices(t,e,i,s){return this.a.copy(t[e]),this.b.copy(t[i]),this.c.copy(t[s]),this}setFromAttributeAndIndices(t,e,i,s){return this.a.fromBufferAttribute(t,e),this.b.fromBufferAttribute(t,i),this.c.fromBufferAttribute(t,s),this}clone(){return new this.constructor().copy(this)}copy(t){return this.a.copy(t.a),this.b.copy(t.b),this.c.copy(t.c),this}getArea(){return Xn.subVectors(this.c,this.b),vi.subVectors(this.a,this.b),Xn.cross(vi).length()*.5}getMidpoint(t){return t.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(t){return n.getNormal(this.a,this.b,this.c,t)}getPlane(t){return t.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(t,e){return n.getBarycoord(t,this.a,this.b,this.c,e)}getInterpolation(t,e,i,s,r){return n.getInterpolation(t,this.a,this.b,this.c,e,i,s,r)}containsPoint(t){return n.containsPoint(t,this.a,this.b,this.c)}isFrontFacing(t){return n.isFrontFacing(this.a,this.b,this.c,t)}intersectsBox(t){return t.intersectsTriangle(this)}closestPointToPoint(t,e){let i=this.a,s=this.b,r=this.c,o,a;Gs.subVectors(s,i),Vs.subVectors(r,i),Vc.subVectors(t,i);let l=Gs.dot(Vc),c=Vs.dot(Vc);if(l<=0&&c<=0)return e.copy(i);Wc.subVectors(t,s);let h=Gs.dot(Wc),f=Vs.dot(Wc);if(h>=0&&f<=h)return e.copy(s);let u=l*f-h*c;if(u<=0&&l>=0&&h<=0&&l-h>0)return o=l/(l-h),e.copy(i).addScaledVector(Gs,o);Xc.subVectors(t,r);let d=Gs.dot(Xc),_=Vs.dot(Xc);if(_>=0&&d<=_)return e.copy(r);let S=d*c-l*_;if(S<=0&&c>=0&&_<=0)return a=c/(c-_),e.copy(i).addScaledVector(Vs,a);let m=h*_-d*f;if(m<=0&&f-h>=0&&d-_>=0)return tf.subVectors(r,s),a=(f-h)/(f-h+(d-_)),e.copy(s).addScaledVector(tf,a);let g=1/(m+S+u);return o=S*g,a=u*g,e.copy(i).addScaledVector(Gs,o).addScaledVector(Vs,a)}equals(t){return t.a.equals(this.a)&&t.b.equals(this.b)&&t.c.equals(this.c)}},ci=class{constructor(t=new W(1/0,1/0,1/0),e=new W(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=t,this.max=e}set(t,e){return this.min.copy(t),this.max.copy(e),this}setFromArray(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e+=3)this.expandByPoint(qn.fromArray(t,e));return this}setFromBufferAttribute(t){this.makeEmpty();for(let e=0,i=t.count;e<i;e++)this.expandByPoint(qn.fromBufferAttribute(t,e));return this}setFromPoints(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e++)this.expandByPoint(t[e]);return this}setFromCenterAndSize(t,e){let i=qn.copy(e).multiplyScalar(.5);return this.min.copy(t).sub(i),this.max.copy(t).add(i),this}setFromObject(t,e=!1){return this.makeEmpty(),this.expandByObject(t,e)}clone(){return new this.constructor().copy(this)}copy(t){return this.min.copy(t.min),this.max.copy(t.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(t){return this.isEmpty()?t.set(0,0,0):t.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(t){return this.isEmpty()?t.set(0,0,0):t.subVectors(this.max,this.min)}expandByPoint(t){return this.min.min(t),this.max.max(t),this}expandByVector(t){return this.min.sub(t),this.max.add(t),this}expandByScalar(t){return this.min.addScalar(-t),this.max.addScalar(t),this}expandByObject(t,e=!1){t.updateWorldMatrix(!1,!1);let i=t.geometry;if(i!==void 0){let r=i.getAttribute("position");if(e===!0&&r!==void 0&&t.isInstancedMesh!==!0&&t.isBatchedMesh!==!0)for(let o=0,a=r.count;o<a;o++)t.isMesh===!0?t.getVertexPosition(o,qn):qn.fromBufferAttribute(r,o),qn.applyMatrix4(t.matrixWorld),this.expandByPoint(qn);else t.boundingBox!==void 0?(t.boundingBox===null&&t.computeBoundingBox(),ia.copy(t.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),ia.copy(i.boundingBox)),ia.applyMatrix4(t.matrixWorld),this.union(ia)}let s=t.children;for(let r=0,o=s.length;r<o;r++)this.expandByObject(s[r],e);return this}containsPoint(t){return t.x>=this.min.x&&t.x<=this.max.x&&t.y>=this.min.y&&t.y<=this.max.y&&t.z>=this.min.z&&t.z<=this.max.z}containsBox(t){return this.min.x<=t.min.x&&t.max.x<=this.max.x&&this.min.y<=t.min.y&&t.max.y<=this.max.y&&this.min.z<=t.min.z&&t.max.z<=this.max.z}getParameter(t,e){return e.set((t.x-this.min.x)/(this.max.x-this.min.x),(t.y-this.min.y)/(this.max.y-this.min.y),(t.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(t){return t.max.x>=this.min.x&&t.min.x<=this.max.x&&t.max.y>=this.min.y&&t.min.y<=this.max.y&&t.max.z>=this.min.z&&t.min.z<=this.max.z}intersectsSphere(t){return this.clampPoint(t.center,qn),qn.distanceToSquared(t.center)<=t.radius*t.radius}intersectsPlane(t){let e,i;return t.normal.x>0?(e=t.normal.x*this.min.x,i=t.normal.x*this.max.x):(e=t.normal.x*this.max.x,i=t.normal.x*this.min.x),t.normal.y>0?(e+=t.normal.y*this.min.y,i+=t.normal.y*this.max.y):(e+=t.normal.y*this.max.y,i+=t.normal.y*this.min.y),t.normal.z>0?(e+=t.normal.z*this.min.z,i+=t.normal.z*this.max.z):(e+=t.normal.z*this.max.z,i+=t.normal.z*this.min.z),e<=-t.constant&&i>=-t.constant}intersectsTriangle(t){if(this.isEmpty())return!1;this.getCenter(Ir),sa.subVectors(this.max,Ir),Ws.subVectors(t.a,Ir),Xs.subVectors(t.b,Ir),qs.subVectors(t.c,Ir),Gi.subVectors(Xs,Ws),Vi.subVectors(qs,Xs),ps.subVectors(Ws,qs);let e=[0,-Gi.z,Gi.y,0,-Vi.z,Vi.y,0,-ps.z,ps.y,Gi.z,0,-Gi.x,Vi.z,0,-Vi.x,ps.z,0,-ps.x,-Gi.y,Gi.x,0,-Vi.y,Vi.x,0,-ps.y,ps.x,0];return!Zc(e,Ws,Xs,qs,sa)||(e=[1,0,0,0,1,0,0,0,1],!Zc(e,Ws,Xs,qs,sa))?!1:(ra.crossVectors(Gi,Vi),e=[ra.x,ra.y,ra.z],Zc(e,Ws,Xs,qs,sa))}clampPoint(t,e){return e.copy(t).clamp(this.min,this.max)}distanceToPoint(t){return this.clampPoint(t,qn).distanceTo(t)}getBoundingSphere(t){return this.isEmpty()?t.makeEmpty():(this.getCenter(t.center),t.radius=this.getSize(qn).length()*.5),t}intersect(t){return this.min.max(t.min),this.max.min(t.max),this.isEmpty()&&this.makeEmpty(),this}union(t){return this.min.min(t.min),this.max.max(t.max),this}applyMatrix4(t){return this.isEmpty()?this:(Si[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(t),Si[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(t),Si[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(t),Si[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(t),Si[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(t),Si[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(t),Si[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(t),Si[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(t),this.setFromPoints(Si),this)}translate(t){return this.min.add(t),this.max.add(t),this}equals(t){return t.min.equals(this.min)&&t.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(t){return this.min.fromArray(t.min),this.max.fromArray(t.max),this}},Si=[new W,new W,new W,new W,new W,new W,new W,new W],qn=new W,ia=new ci,Ws=new W,Xs=new W,qs=new W,Gi=new W,Vi=new W,ps=new W,Ir=new W,sa=new W,ra=new W,ms=new W;function Zc(n,t,e,i,s){for(let r=0,o=n.length-3;r<=o;r+=3){ms.fromArray(n,r);let a=s.x*Math.abs(ms.x)+s.y*Math.abs(ms.y)+s.z*Math.abs(ms.z),l=t.dot(ms),c=e.dot(ms),h=i.dot(ms);if(Math.max(-Math.max(l,c,h),Math.min(l,c,h))>a)return!1}return!0}var Ye=new W,oa=new xt,cm=0,Yn=class extends li{constructor(t,e,i=!1){if(super(),Array.isArray(t))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:cm++}),this.name="",this.array=t,this.itemSize=e,this.count=t!==void 0?t.length/e:0,this.normalized=i,this.usage=ed,this.updateRanges=[],this.gpuType=zn,this.version=0,this._normalizationScale=t!==void 0?Gh(t):void 0}onUploadCallback(){}set needsUpdate(t){t===!0&&this.version++}setUsage(t){return this.usage=t,this}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}copy(t){return this.name=t.name,this.array=new t.array.constructor(t.array),this.itemSize=t.itemSize,this.count=t.count,this.normalized=t.normalized,this.usage=t.usage,this.gpuType=t.gpuType,this._normalizationScale=t._normalizationScale,this}copyAt(t,e,i){t*=this.itemSize,i*=e.itemSize;for(let s=0,r=this.itemSize;s<r;s++)this.array[t+s]=e.array[i+s];return this}copyArray(t){return this.array.set(t),this}applyMatrix3(t){if(this.itemSize===2)for(let e=0,i=this.count;e<i;e++)oa.fromBufferAttribute(this,e),oa.applyMatrix3(t),this.setXY(e,oa.x,oa.y);else if(this.itemSize===3)for(let e=0,i=this.count;e<i;e++)Ye.fromBufferAttribute(this,e),Ye.applyMatrix3(t),this.setXYZ(e,Ye.x,Ye.y,Ye.z);return this}applyMatrix4(t){for(let e=0,i=this.count;e<i;e++)Ye.fromBufferAttribute(this,e),Ye.applyMatrix4(t),this.setXYZ(e,Ye.x,Ye.y,Ye.z);return this}applyNormalMatrix(t){for(let e=0,i=this.count;e<i;e++)Ye.fromBufferAttribute(this,e),Ye.applyNormalMatrix(t),this.setXYZ(e,Ye.x,Ye.y,Ye.z);return this}transformDirection(t){for(let e=0,i=this.count;e<i;e++)Ye.fromBufferAttribute(this,e),Ye.transformDirection(t),this.setXYZ(e,Ye.x,Ye.y,Ye.z);return this}set(t,e=0){return this.array.set(t,e),this}getComponent(t,e){let i=this.array[t*this.itemSize+e];return this.normalized&&(i=this._denormalize(i)),i}setComponent(t,e,i){return this.normalized&&(i=this._normalize(i)),this.array[t*this.itemSize+e]=i,this}getX(t){let e=this.array[t*this.itemSize];return this.normalized&&(e=this._denormalize(e)),e}setX(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize]=e,this}getY(t){let e=this.array[t*this.itemSize+1];return this.normalized&&(e=this._denormalize(e)),e}setY(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+1]=e,this}getZ(t){let e=this.array[t*this.itemSize+2];return this.normalized&&(e=this._denormalize(e)),e}setZ(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+2]=e,this}getW(t){let e=this.array[t*this.itemSize+3];return this.normalized&&(e=this._denormalize(e)),e}setW(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+3]=e,this}setXY(t,e,i){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i)),this.array[t+0]=e,this.array[t+1]=i,this}setXYZ(t,e,i,s){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this}setXYZW(t,e,i,s,r){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s),r=this._normalize(r)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this.array[t+3]=r,this}onUpload(t){return this.onUploadCallback=t,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let t={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return t.name=this.name,t.usage=this.usage,t.gpuType=this.gpuType,t}dispose(){this.dispatchEvent({type:"dispose"})}_denormalize(t){let e=this._normalizationScale;return e!==void 0?Math.max(t/e,-1):Kp(t,this.array)}_normalize(t){let e=this._normalizationScale;return e!==void 0?Math.round(t*e):Qp(t,this.array)}};var Wr=class extends Yn{constructor(t,e,i){super(new Uint16Array(t),e,i)}};var Xr=class extends Yn{constructor(t,e,i){super(new Uint32Array(t),e,i)}};var Te=class extends Yn{constructor(t,e,i){super(new Float32Array(t),e,i)}},hm=new ci,Lr=new W,Jc=new W,qi=class{constructor(t=new W,e=-1){this.isSphere=!0,this.center=t,this.radius=e}set(t,e){return this.center.copy(t),this.radius=e,this}setFromPoints(t,e){let i=this.center;e!==void 0?i.copy(e):hm.setFromPoints(t).getCenter(i);let s=0;for(let r=0,o=t.length;r<o;r++)s=Math.max(s,i.distanceToSquared(t[r]));return this.radius=Math.sqrt(s),this}copy(t){return this.center.copy(t.center),this.radius=t.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(t){return t.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(t){return t.distanceTo(this.center)-this.radius}intersectsSphere(t){let e=this.radius+t.radius;return t.center.distanceToSquared(this.center)<=e*e}intersectsBox(t){return t.intersectsSphere(this)}intersectsPlane(t){return Math.abs(t.distanceToPoint(this.center))<=this.radius}clampPoint(t,e){let i=this.center.distanceToSquared(t);return e.copy(t),i>this.radius*this.radius&&(e.sub(this.center).normalize(),e.multiplyScalar(this.radius).add(this.center)),e}getBoundingBox(t){return this.isEmpty()?(t.makeEmpty(),t):(t.set(this.center,this.center),t.expandByScalar(this.radius),t)}applyMatrix4(t){return this.center.applyMatrix4(t),this.radius=this.radius*t.getMaxScaleOnAxis(),this}translate(t){return this.center.add(t),this}expandByPoint(t){if(this.isEmpty())return this.center.copy(t),this.radius=0,this;Lr.subVectors(t,this.center);let e=Lr.lengthSq();if(e>this.radius*this.radius){let i=Math.sqrt(e),s=(i-this.radius)*.5;this.center.addScaledVector(Lr,s/i),this.radius+=s}return this}union(t){return t.isEmpty()?this:this.isEmpty()?(this.copy(t),this):(this.center.equals(t.center)===!0?this.radius=Math.max(this.radius,t.radius):(Jc.subVectors(t.center,this.center).setLength(t.radius),this.expandByPoint(Lr.copy(t.center).add(Jc)),this.expandByPoint(Lr.copy(t.center).sub(Jc))),this)}equals(t){return t.center.equals(this.center)&&t.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(t){return this.radius=t.radius,this.center.fromArray(t.center),this}},um=0,On=new De,Kc=new Je,Ys=new W,En=new ci,Dr=new ci,en=new W,an=class n extends li{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:um++}),this.uuid=pr(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={},this._transformed=!1}getIndex(){return this.index}setIndex(t){return Array.isArray(t)?this.index=new($p(t)?Xr:Wr)(t,1):this.index=t,this}setIndirect(t,e=0){return this.indirect=t,this.indirectOffset=e,this}getIndirect(){return this.indirect}getAttribute(t){return this.attributes[t]}setAttribute(t,e){return this.attributes[t]=e,this}deleteAttribute(t){return delete this.attributes[t],this}hasAttribute(t){return this.attributes[t]!==void 0}addGroup(t,e,i=0){this.groups.push({start:t,count:e,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(t,e){this.drawRange.start=t,this.drawRange.count=e}applyMatrix4(t){let e=this.attributes.position;e!==void 0&&(e.applyMatrix4(t),e.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let r=new oe().getNormalMatrix(t);i.applyNormalMatrix(r),i.needsUpdate=!0}let s=this.attributes.tangent;return s!==void 0&&(s.transformDirection(t),s.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this._transformed=!0,this}applyQuaternion(t){return On.makeRotationFromQuaternion(t),this.applyMatrix4(On),this}rotateX(t){return On.makeRotationX(t),this.applyMatrix4(On),this}rotateY(t){return On.makeRotationY(t),this.applyMatrix4(On),this}rotateZ(t){return On.makeRotationZ(t),this.applyMatrix4(On),this}translate(t,e,i){return On.makeTranslation(t,e,i),this.applyMatrix4(On),this}scale(t,e,i){return On.makeScale(t,e,i),this.applyMatrix4(On),this}lookAt(t){return Kc.lookAt(t),Kc.updateMatrix(),this.applyMatrix4(Kc.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(Ys).negate(),this.translate(Ys.x,Ys.y,Ys.z),this}setFromPoints(t){let e=this.getAttribute("position");if(e===void 0){let i=[];for(let s=0,r=t.length;s<r;s++){let o=t[s];i.push(o.x,o.y,o.z||0)}this.setAttribute("position",new Te(i,3))}else{let i=Math.min(t.length,e.count);for(let s=0;s<i;s++){let r=t[s];e.setXYZ(s,r.x,r.y,r.z||0)}t.length>e.count&&jt("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),e.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new ci);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){ne("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new W(-1/0,-1/0,-1/0),new W(1/0,1/0,1/0));return}if(t!==void 0){if(this.boundingBox.setFromBufferAttribute(t),e)for(let i=0,s=e.length;i<s;i++){let r=e[i];En.setFromBufferAttribute(r),this.morphTargetsRelative?(en.addVectors(this.boundingBox.min,En.min),this.boundingBox.expandByPoint(en),en.addVectors(this.boundingBox.max,En.max),this.boundingBox.expandByPoint(en)):(this.boundingBox.expandByPoint(En.min),this.boundingBox.expandByPoint(En.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&ne('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new qi);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){ne("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new W,1/0);return}if(t){let i=this.boundingSphere.center;if(En.setFromBufferAttribute(t),e)for(let r=0,o=e.length;r<o;r++){let a=e[r];Dr.setFromBufferAttribute(a),this.morphTargetsRelative?(en.addVectors(En.min,Dr.min),En.expandByPoint(en),en.addVectors(En.max,Dr.max),En.expandByPoint(en)):(En.expandByPoint(Dr.min),En.expandByPoint(Dr.max))}En.getCenter(i);let s=0;for(let r=0,o=t.count;r<o;r++)en.fromBufferAttribute(t,r),s=Math.max(s,i.distanceToSquared(en));if(e)for(let r=0,o=e.length;r<o;r++){let a=e[r],l=this.morphTargetsRelative;for(let c=0,h=a.count;c<h;c++)en.fromBufferAttribute(a,c),l&&(Ys.fromBufferAttribute(t,c),en.add(Ys)),s=Math.max(s,i.distanceToSquared(en))}this.boundingSphere.radius=Math.sqrt(s),isNaN(this.boundingSphere.radius)&&ne('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let t=this.index,e=this.attributes;if(t===null||e.position===void 0||e.normal===void 0||e.uv===void 0){ne("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=e.position,s=e.normal,r=e.uv,o=this.getAttribute("tangent");(o===void 0||o.count!==i.count)&&(o=new Yn(new Float32Array(4*i.count),4),this.setAttribute("tangent",o));let a=[],l=[],c=new Uint8Array(i.count);for(let A=0;A<i.count;A++)a[A]=new W,l[A]=new W;let h=new W,f=new W,u=new W,d=new xt,_=new xt,S=new xt,m=new W,g=new W;function x(A,E,R){c[A]=c[E]=c[R]=1,h.fromBufferAttribute(i,A),f.fromBufferAttribute(i,E),u.fromBufferAttribute(i,R),d.fromBufferAttribute(r,A),_.fromBufferAttribute(r,E),S.fromBufferAttribute(r,R),f.sub(h),u.sub(h),_.sub(d),S.sub(d);let O=1/(_.x*S.y-S.x*_.y);isFinite(O)&&(m.copy(f).multiplyScalar(S.y).addScaledVector(u,-_.y).multiplyScalar(O),g.copy(u).multiplyScalar(_.x).addScaledVector(f,-S.x).multiplyScalar(O),a[A].add(m),a[E].add(m),a[R].add(m),l[A].add(g),l[E].add(g),l[R].add(g))}let w=this.groups;w.length===0&&(w=[{start:0,count:t.count}]);for(let A=0,E=w.length;A<E;++A){let R=w[A],O=R.start,H=R.count;for(let N=O,D=O+H;N<D;N+=3)x(t.getX(N+0),t.getX(N+1),t.getX(N+2))}let M=new W,C=new W,T=new W,p=new W;function v(A){T.fromBufferAttribute(s,A),p.copy(T);let E=a[A];M.copy(E),M.sub(T.multiplyScalar(T.dot(E))).normalize(),C.crossVectors(p,E);let O=C.dot(l[A])<0?-1:1;o.setXYZW(A,M.x,M.y,M.z,O)}for(let A=0,E=i.count;A<E;++A)c[A]&&v(A);this._transformed=!0}computeVertexNormals(){let t=this.index,e=this.getAttribute("position");if(e!==void 0){let i=this.getAttribute("normal");if(i===void 0||i.count!==e.count)i=new Yn(new Float32Array(e.count*3),3),this.setAttribute("normal",i);else for(let u=0,d=i.count;u<d;u++)i.setXYZ(u,0,0,0);let s=new W,r=new W,o=new W,a=new W,l=new W,c=new W,h=new W,f=new W;if(t)for(let u=0,d=t.count;u<d;u+=3){let _=t.getX(u+0),S=t.getX(u+1),m=t.getX(u+2);s.fromBufferAttribute(e,_),r.fromBufferAttribute(e,S),o.fromBufferAttribute(e,m),h.subVectors(o,r),f.subVectors(s,r),h.cross(f),a.fromBufferAttribute(i,_),l.fromBufferAttribute(i,S),c.fromBufferAttribute(i,m),a.add(h),l.add(h),c.add(h),i.setXYZ(_,a.x,a.y,a.z),i.setXYZ(S,l.x,l.y,l.z),i.setXYZ(m,c.x,c.y,c.z)}else for(let u=0,d=e.count;u<d;u+=3)s.fromBufferAttribute(e,u+0),r.fromBufferAttribute(e,u+1),o.fromBufferAttribute(e,u+2),h.subVectors(o,r),f.subVectors(s,r),h.cross(f),i.setXYZ(u+0,h.x,h.y,h.z),i.setXYZ(u+1,h.x,h.y,h.z),i.setXYZ(u+2,h.x,h.y,h.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let t=this.attributes.normal;for(let e=0,i=t.count;e<i;e++)en.fromBufferAttribute(t,e),en.normalize(),t.setXYZ(e,en.x,en.y,en.z)}toNonIndexed(){function t(a,l){let c=a.array,h=a.itemSize,f=a.normalized,u=new c.constructor(l.length*h),d=0,_=0;for(let S=0,m=l.length;S<m;S++){a.isInterleavedBufferAttribute?d=l[S]*a.data.stride+a.offset:d=l[S]*h;for(let g=0;g<h;g++)u[_++]=c[d++]}return new Yn(u,h,f)}if(this.index===null)return jt("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let e=new n,i=this.index.array,s=this.attributes;for(let a in s){let l=s[a],c=t(l,i);e.setAttribute(a,c)}let r=this.morphAttributes;for(let a in r){let l=[],c=r[a];for(let h=0,f=c.length;h<f;h++){let u=c[h],d=t(u,i);l.push(d)}e.morphAttributes[a]=l}e.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,l=o.length;a<l;a++){let c=o[a];e.addGroup(c.start,c.count,c.materialIndex)}return e}toJSON(){let t={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(t.uuid=this.uuid,t.type=this.parameters!==void 0&&this._transformed===!0?"BufferGeometry":this.type,t.name=this.name,Object.keys(this.userData).length>0&&(t.userData=this.userData),this.parameters!==void 0&&this._transformed!==!0){let l=this.parameters;for(let c in l)l[c]!==void 0&&(t[c]=l[c]);return t}t.data={attributes:{}};let e=this.index;e!==null&&(t.data.index={type:e.array.constructor.name,array:Array.prototype.slice.call(e.array)});let i=this.attributes;for(let l in i){let c=i[l];t.data.attributes[l]=c.toJSON(t.data)}let s={},r=!1;for(let l in this.morphAttributes){let c=this.morphAttributes[l],h=[];for(let f=0,u=c.length;f<u;f++){let d=c[f];h.push(d.toJSON(t.data))}h.length>0&&(s[l]=h,r=!0)}r&&(t.data.morphAttributes=s,t.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(t.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(t.data.boundingSphere=a.toJSON()),t}clone(){return new this.constructor().copy(this)}copy(t){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let e={};this.name=t.name;let i=t.index;i!==null&&this.setIndex(i.clone());let s=t.attributes;for(let c in s){let h=s[c];this.setAttribute(c,h.clone(e))}let r=t.morphAttributes;for(let c in r){let h=[],f=r[c];for(let u=0,d=f.length;u<d;u++)h.push(f[u].clone(e));this.morphAttributes[c]=h}this.morphTargetsRelative=t.morphTargetsRelative;let o=t.groups;for(let c=0,h=o.length;c<h;c++){let f=o[c];this.addGroup(f.start,f.count,f.materialIndex)}let a=t.boundingBox;a!==null&&(this.boundingBox=a.clone());let l=t.boundingSphere;return l!==null&&(this.boundingSphere=l.clone()),this.drawRange.start=t.drawRange.start,this.drawRange.count=t.drawRange.count,this.userData=t.userData,this._transformed=t._transformed,this}dispose(){this.dispatchEvent({type:"dispose"})}};var Qc=new W,fm=new W,dm=new oe,An=class{constructor(t=new W(1,0,0),e=0){this.isPlane=!0,this.normal=t,this.constant=e}set(t,e){return this.normal.copy(t),this.constant=e,this}setComponents(t,e,i,s){return this.normal.set(t,e,i),this.constant=s,this}setFromNormalAndCoplanarPoint(t,e){return this.normal.copy(t),this.constant=-e.dot(this.normal),this}setFromCoplanarPoints(t,e,i){let s=Qc.subVectors(i,e).cross(fm.subVectors(t,e)).normalize();return this.setFromNormalAndCoplanarPoint(s,t),this}copy(t){return this.normal.copy(t.normal),this.constant=t.constant,this}normalize(){let t=1/this.normal.length();return this.normal.multiplyScalar(t),this.constant*=t,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(t){return this.normal.dot(t)+this.constant}distanceToSphere(t){return this.distanceToPoint(t.center)-t.radius}projectPoint(t,e){return e.copy(t).addScaledVector(this.normal,-this.distanceToPoint(t))}intersectLine(t,e,i=!0){let s=t.delta(Qc),r=this.normal.dot(s);if(r===0)return this.distanceToPoint(t.start)===0?e.copy(t.start):null;let o=-(t.start.dot(this.normal)+this.constant)/r;return i===!0&&(o<0||o>1)?null:e.copy(t.start).addScaledVector(s,o)}intersectsLine(t){let e=this.distanceToPoint(t.start),i=this.distanceToPoint(t.end);return e<0&&i>0||i<0&&e>0}intersectsBox(t){return t.intersectsPlane(this)}intersectsSphere(t){return t.intersectsPlane(this)}coplanarPoint(t){return t.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(t,e){let i=e||dm.getNormalMatrix(t),s=this.coplanarPoint(Qc).applyMatrix4(t),r=this.normal.applyMatrix3(i).normalize();return this.constant=-s.dot(r),this}translate(t){return this.constant-=t.dot(this.normal),this}equals(t){return t.normal.equals(this.normal)&&t.constant===this.constant}clone(){return new this.constructor().copy(this)}toJSON(){return{normal:this.normal.toArray(),constant:this.constant}}fromJSON(t){return this.normal.fromArray(t.normal),this.constant=t.constant,this}},pm=0,Ai=class extends li{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:pm++}),this.uuid=pr(),this.name="",this.type="Material",this.blending=ur,this.side=es,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Sh,this.blendDst=bh,this.blendEquation=ws,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new ce(0,0,0),this.blendAlpha=0,this.depthFunc=js,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=Zf,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=wa,this.stencilZFail=wa,this.stencilZPass=wa,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(t){this._alphaTest>0!=t>0&&this.version++,this._alphaTest=t}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(t){if(t!==void 0)for(let e in t){let i=t[e];if(i===void 0){jt(`Material: parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){jt(`Material: '${e}' is not a property of THREE.${this.type}.`);continue}s&&s.isColor?s.set(i):s&&s.isVector2&&i&&i.isVector2||s&&s.isEuler&&i&&i.isEuler||s&&s.isVector3&&i&&i.isVector3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";e&&(t={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,i.blending=this.blending,i.side=this.side,i.shadowSide=this.shadowSide,i.vertexColors=this.vertexColors,i.opacity=this.opacity,i.transparent=this.transparent,i.blendSrc=this.blendSrc,i.blendDst=this.blendDst,i.blendEquation=this.blendEquation,i.blendSrcAlpha=this.blendSrcAlpha,i.blendDstAlpha=this.blendDstAlpha,i.blendEquationAlpha=this.blendEquationAlpha,i.blendColor=this.blendColor.getHex(),i.blendAlpha=this.blendAlpha,i.depthFunc=this.depthFunc,i.depthTest=this.depthTest,i.depthWrite=this.depthWrite,i.colorWrite=this.colorWrite,i.clipIntersection=this.clipIntersection,i.clipShadows=this.clipShadows,i.stencilWriteMask=this.stencilWriteMask,i.stencilFunc=this.stencilFunc,i.stencilRef=this.stencilRef,i.stencilFuncMask=this.stencilFuncMask,i.stencilFail=this.stencilFail,i.stencilZFail=this.stencilZFail,i.stencilZPass=this.stencilZPass,i.stencilWrite=this.stencilWrite,i.polygonOffset=this.polygonOffset,i.polygonOffsetFactor=this.polygonOffsetFactor,i.polygonOffsetUnits=this.polygonOffsetUnits,i.dithering=this.dithering,i.alphaTest=this.alphaTest,i.alphaHash=this.alphaHash,i.alphaToCoverage=this.alphaToCoverage,i.premultipliedAlpha=this.premultipliedAlpha,i.forceSinglePass=this.forceSinglePass,i.allowOverride=this.allowOverride,i.visible=this.visible,i.toneMapped=this.toneMapped,i.name=this.name,this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.diffuseRoughness!==void 0&&(i.diffuseRoughness=this.diffuseRoughness),this.diffuseRoughnessMap&&this.diffuseRoughnessMap.isTexture&&(i.diffuseRoughnessMap=this.diffuseRoughnessMap.toJSON(t).uuid),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(t).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(t).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(t).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(t).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(t).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.retroreflectivity!==void 0&&(i.retroreflectivity=this.retroreflectivity),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessMinimum!==void 0&&(i.iridescenceThicknessMinimum=this.iridescenceThicknessMinimum),this.iridescenceThicknessMaximum!==void 0&&(i.iridescenceThicknessMaximum=this.iridescenceThicknessMaximum),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(t).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(t).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(t).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(t).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(t).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(t).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(t).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(t).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(t).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(t).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(t).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(t).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(t).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(t).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(t).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(t).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(t).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(t).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(t).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(t).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(t).uuid),this.attenuationDistance!==void 0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),Array.isArray(this.clippingPlanes)&&this.clippingPlanes.length>0&&(i.clippingPlanes=this.clippingPlanes.map(r=>r.toJSON())),this.rotation!==void 0&&(i.rotation=this.rotation),this.depthPacking!==void 0&&(i.depthPacking=this.depthPacking),this.linewidth!==void 0&&(i.linewidth=this.linewidth),this.linecap!==void 0&&(i.linecap=this.linecap),this.linejoin!==void 0&&(i.linejoin=this.linejoin),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.wireframe!==void 0&&(i.wireframe=this.wireframe),this.wireframeLinewidth!==void 0&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!==void 0&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!==void 0&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading!==void 0&&(i.flatShading=this.flatShading),this.fog!==void 0&&(i.fog=this.fog),Object.keys(this.userData).length>0&&(i.userData=this.userData);function s(r){let o=[];for(let a in r){let l=r[a];delete l.metadata,o.push(l)}return o}if(e){let r=s(t.textures),o=s(t.images);r.length>0&&(i.textures=r),o.length>0&&(i.images=o)}return i}fromJSON(t,e){if(t.uuid!==void 0&&(this.uuid=t.uuid),t.name!==void 0&&(this.name=t.name),t.color!==void 0&&this.color!==void 0&&this.color.setHex(t.color),t.roughness!==void 0&&(this.roughness=t.roughness),t.metalness!==void 0&&(this.metalness=t.metalness),t.sheen!==void 0&&(this.sheen=t.sheen),t.sheenColor!==void 0&&(this.sheenColor=new ce().setHex(t.sheenColor)),t.sheenRoughness!==void 0&&(this.sheenRoughness=t.sheenRoughness),t.emissive!==void 0&&this.emissive!==void 0&&this.emissive.setHex(t.emissive),t.specular!==void 0&&this.specular!==void 0&&this.specular.setHex(t.specular),t.specularIntensity!==void 0&&(this.specularIntensity=t.specularIntensity),t.specularColor!==void 0&&this.specularColor!==void 0&&this.specularColor.setHex(t.specularColor),t.shininess!==void 0&&(this.shininess=t.shininess),t.clearcoat!==void 0&&(this.clearcoat=t.clearcoat),t.clearcoatRoughness!==void 0&&(this.clearcoatRoughness=t.clearcoatRoughness),t.diffuseRoughness!==void 0&&(this.diffuseRoughness=t.diffuseRoughness),t.dispersion!==void 0&&(this.dispersion=t.dispersion),t.retroreflectivity!==void 0&&(this.retroreflectivity=t.retroreflectivity),t.iridescence!==void 0&&(this.iridescence=t.iridescence),t.iridescenceIOR!==void 0&&(this.iridescenceIOR=t.iridescenceIOR),t.iridescenceThicknessMinimum!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum),t.iridescenceThicknessMaximum!==void 0&&(this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum),t.iridescenceThicknessRange!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessRange[0],this.iridescenceThicknessMaximum=t.iridescenceThicknessRange[1]),t.transmission!==void 0&&(this.transmission=t.transmission),t.thickness!==void 0&&(this.thickness=t.thickness),t.attenuationDistance!==void 0&&(this.attenuationDistance=t.attenuationDistance),t.attenuationColor!==void 0&&this.attenuationColor!==void 0&&this.attenuationColor.setHex(t.attenuationColor),t.anisotropy!==void 0&&(this.anisotropy=t.anisotropy),t.anisotropyRotation!==void 0&&(this.anisotropyRotation=t.anisotropyRotation),t.fog!==void 0&&(this.fog=t.fog),t.flatShading!==void 0&&(this.flatShading=t.flatShading),t.blending!==void 0&&(this.blending=t.blending),t.combine!==void 0&&(this.combine=t.combine),t.side!==void 0&&(this.side=t.side),t.shadowSide!==void 0&&(this.shadowSide=t.shadowSide),t.opacity!==void 0&&(this.opacity=t.opacity),t.transparent!==void 0&&(this.transparent=t.transparent),t.alphaTest!==void 0&&(this.alphaTest=t.alphaTest),t.alphaHash!==void 0&&(this.alphaHash=t.alphaHash),t.depthFunc!==void 0&&(this.depthFunc=t.depthFunc),t.depthTest!==void 0&&(this.depthTest=t.depthTest),t.depthWrite!==void 0&&(this.depthWrite=t.depthWrite),t.colorWrite!==void 0&&(this.colorWrite=t.colorWrite),t.clippingPlanes!==void 0&&(this.clippingPlanes=t.clippingPlanes.map(i=>new An().fromJSON(i))),t.clipIntersection!==void 0&&(this.clipIntersection=t.clipIntersection),t.clipShadows!==void 0&&(this.clipShadows=t.clipShadows),t.depthPacking!==void 0&&(this.depthPacking=t.depthPacking),t.blendSrc!==void 0&&(this.blendSrc=t.blendSrc),t.blendDst!==void 0&&(this.blendDst=t.blendDst),t.blendEquation!==void 0&&(this.blendEquation=t.blendEquation),t.blendSrcAlpha!==void 0&&(this.blendSrcAlpha=t.blendSrcAlpha),t.blendDstAlpha!==void 0&&(this.blendDstAlpha=t.blendDstAlpha),t.blendEquationAlpha!==void 0&&(this.blendEquationAlpha=t.blendEquationAlpha),t.blendColor!==void 0&&this.blendColor!==void 0&&this.blendColor.setHex(t.blendColor),t.blendAlpha!==void 0&&(this.blendAlpha=t.blendAlpha),t.stencilWriteMask!==void 0&&(this.stencilWriteMask=t.stencilWriteMask),t.stencilFunc!==void 0&&(this.stencilFunc=t.stencilFunc),t.stencilRef!==void 0&&(this.stencilRef=t.stencilRef),t.stencilFuncMask!==void 0&&(this.stencilFuncMask=t.stencilFuncMask),t.stencilFail!==void 0&&(this.stencilFail=t.stencilFail),t.stencilZFail!==void 0&&(this.stencilZFail=t.stencilZFail),t.stencilZPass!==void 0&&(this.stencilZPass=t.stencilZPass),t.stencilWrite!==void 0&&(this.stencilWrite=t.stencilWrite),t.wireframe!==void 0&&(this.wireframe=t.wireframe),t.wireframeLinewidth!==void 0&&(this.wireframeLinewidth=t.wireframeLinewidth),t.wireframeLinecap!==void 0&&(this.wireframeLinecap=t.wireframeLinecap),t.wireframeLinejoin!==void 0&&(this.wireframeLinejoin=t.wireframeLinejoin),t.rotation!==void 0&&(this.rotation=t.rotation),t.linewidth!==void 0&&(this.linewidth=t.linewidth),t.linecap!==void 0&&(this.linecap=t.linecap),t.linejoin!==void 0&&(this.linejoin=t.linejoin),t.dashSize!==void 0&&(this.dashSize=t.dashSize),t.gapSize!==void 0&&(this.gapSize=t.gapSize),t.scale!==void 0&&(this.scale=t.scale),t.polygonOffset!==void 0&&(this.polygonOffset=t.polygonOffset),t.polygonOffsetFactor!==void 0&&(this.polygonOffsetFactor=t.polygonOffsetFactor),t.polygonOffsetUnits!==void 0&&(this.polygonOffsetUnits=t.polygonOffsetUnits),t.dithering!==void 0&&(this.dithering=t.dithering),t.alphaToCoverage!==void 0&&(this.alphaToCoverage=t.alphaToCoverage),t.premultipliedAlpha!==void 0&&(this.premultipliedAlpha=t.premultipliedAlpha),t.forceSinglePass!==void 0&&(this.forceSinglePass=t.forceSinglePass),t.allowOverride!==void 0&&(this.allowOverride=t.allowOverride),t.visible!==void 0&&(this.visible=t.visible),t.toneMapped!==void 0&&(this.toneMapped=t.toneMapped),t.userData!==void 0&&(this.userData=t.userData),t.vertexColors!==void 0&&(typeof t.vertexColors=="number"?this.vertexColors=t.vertexColors>0:this.vertexColors=t.vertexColors),t.size!==void 0&&(this.size=t.size),t.sizeAttenuation!==void 0&&(this.sizeAttenuation=t.sizeAttenuation),t.map!==void 0&&(this.map=e[t.map]||null),t.matcap!==void 0&&(this.matcap=e[t.matcap]||null),t.alphaMap!==void 0&&(this.alphaMap=e[t.alphaMap]||null),t.bumpMap!==void 0&&(this.bumpMap=e[t.bumpMap]||null),t.bumpScale!==void 0&&(this.bumpScale=t.bumpScale),t.normalMap!==void 0&&(this.normalMap=e[t.normalMap]||null),t.normalMapType!==void 0&&(this.normalMapType=t.normalMapType),t.normalScale!==void 0){let i=t.normalScale;Array.isArray(i)===!1&&(i=[i,i]),this.normalScale=new xt().fromArray(i)}return t.displacementMap!==void 0&&(this.displacementMap=e[t.displacementMap]||null),t.displacementScale!==void 0&&(this.displacementScale=t.displacementScale),t.displacementBias!==void 0&&(this.displacementBias=t.displacementBias),t.roughnessMap!==void 0&&(this.roughnessMap=e[t.roughnessMap]||null),t.metalnessMap!==void 0&&(this.metalnessMap=e[t.metalnessMap]||null),t.emissiveMap!==void 0&&(this.emissiveMap=e[t.emissiveMap]||null),t.emissiveIntensity!==void 0&&(this.emissiveIntensity=t.emissiveIntensity),t.specularMap!==void 0&&(this.specularMap=e[t.specularMap]||null),t.specularIntensityMap!==void 0&&(this.specularIntensityMap=e[t.specularIntensityMap]||null),t.specularColorMap!==void 0&&(this.specularColorMap=e[t.specularColorMap]||null),t.envMap!==void 0&&(this.envMap=e[t.envMap]||null),t.envMapRotation!==void 0&&this.envMapRotation.fromArray(t.envMapRotation),t.envMapIntensity!==void 0&&(this.envMapIntensity=t.envMapIntensity),t.reflectivity!==void 0&&(this.reflectivity=t.reflectivity),t.refractionRatio!==void 0&&(this.refractionRatio=t.refractionRatio),t.lightMap!==void 0&&(this.lightMap=e[t.lightMap]||null),t.lightMapIntensity!==void 0&&(this.lightMapIntensity=t.lightMapIntensity),t.aoMap!==void 0&&(this.aoMap=e[t.aoMap]||null),t.aoMapIntensity!==void 0&&(this.aoMapIntensity=t.aoMapIntensity),t.gradientMap!==void 0&&(this.gradientMap=e[t.gradientMap]||null),t.clearcoatMap!==void 0&&(this.clearcoatMap=e[t.clearcoatMap]||null),t.clearcoatRoughnessMap!==void 0&&(this.clearcoatRoughnessMap=e[t.clearcoatRoughnessMap]||null),t.clearcoatNormalMap!==void 0&&(this.clearcoatNormalMap=e[t.clearcoatNormalMap]||null),t.clearcoatNormalScale!==void 0&&(this.clearcoatNormalScale=new xt().fromArray(t.clearcoatNormalScale)),t.diffuseRoughnessMap!==void 0&&(this.diffuseRoughnessMap=e[t.diffuseRoughnessMap]||null),t.iridescenceMap!==void 0&&(this.iridescenceMap=e[t.iridescenceMap]||null),t.iridescenceThicknessMap!==void 0&&(this.iridescenceThicknessMap=e[t.iridescenceThicknessMap]||null),t.transmissionMap!==void 0&&(this.transmissionMap=e[t.transmissionMap]||null),t.thicknessMap!==void 0&&(this.thicknessMap=e[t.thicknessMap]||null),t.anisotropyMap!==void 0&&(this.anisotropyMap=e[t.anisotropyMap]||null),t.sheenColorMap!==void 0&&(this.sheenColorMap=e[t.sheenColorMap]||null),t.sheenRoughnessMap!==void 0&&(this.sheenRoughnessMap=e[t.sheenRoughnessMap]||null),this}clone(){return new this.constructor().copy(this)}copy(t){this.name=t.name,this.blending=t.blending,this.side=t.side,this.vertexColors=t.vertexColors,this.opacity=t.opacity,this.transparent=t.transparent,this.blendSrc=t.blendSrc,this.blendDst=t.blendDst,this.blendEquation=t.blendEquation,this.blendSrcAlpha=t.blendSrcAlpha,this.blendDstAlpha=t.blendDstAlpha,this.blendEquationAlpha=t.blendEquationAlpha,this.blendColor.copy(t.blendColor),this.blendAlpha=t.blendAlpha,this.depthFunc=t.depthFunc,this.depthTest=t.depthTest,this.depthWrite=t.depthWrite,this.stencilWriteMask=t.stencilWriteMask,this.stencilFunc=t.stencilFunc,this.stencilRef=t.stencilRef,this.stencilFuncMask=t.stencilFuncMask,this.stencilFail=t.stencilFail,this.stencilZFail=t.stencilZFail,this.stencilZPass=t.stencilZPass,this.stencilWrite=t.stencilWrite;let e=t.clippingPlanes,i=null;if(e!==null){let s=e.length;i=new Array(s);for(let r=0;r!==s;++r)i[r]=e[r].clone()}return this.clippingPlanes=i,this.clipIntersection=t.clipIntersection,this.clipShadows=t.clipShadows,this.shadowSide=t.shadowSide,this.colorWrite=t.colorWrite,this.precision=t.precision,this.polygonOffset=t.polygonOffset,this.polygonOffsetFactor=t.polygonOffsetFactor,this.polygonOffsetUnits=t.polygonOffsetUnits,this.dithering=t.dithering,this.alphaTest=t.alphaTest,this.alphaHash=t.alphaHash,this.alphaToCoverage=t.alphaToCoverage,this.premultipliedAlpha=t.premultipliedAlpha,this.forceSinglePass=t.forceSinglePass,this.allowOverride=t.allowOverride,this.visible=t.visible,this.toneMapped=t.toneMapped,this.userData=JSON.parse(JSON.stringify(t.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(t){t===!0&&this.version++}};var bi=new W,jc=new W,aa=new W,la=new W,qr=class{constructor(t=new W,e=new W(0,0,-1)){this.origin=t,this.direction=e}set(t,e){return this.origin.copy(t),this.direction.copy(e),this}copy(t){return this.origin.copy(t.origin),this.direction.copy(t.direction),this}at(t,e){return e.copy(this.origin).addScaledVector(this.direction,t)}lookAt(t){return this.direction.copy(t).sub(this.origin).normalize(),this}recast(t){return this.origin.copy(this.at(t,bi)),this}closestPointToPoint(t,e){e.subVectors(t,this.origin);let i=e.dot(this.direction);return i<0?e.copy(this.origin):e.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(t){return Math.sqrt(this.distanceSqToPoint(t))}distanceSqToPoint(t){let e=bi.subVectors(t,this.origin).dot(this.direction);return e<0?this.origin.distanceToSquared(t):(bi.copy(this.origin).addScaledVector(this.direction,e),bi.distanceToSquared(t))}distanceSqToSegment(t,e,i,s){jc.copy(t).add(e).multiplyScalar(.5),aa.copy(e).sub(t).normalize(),la.copy(this.origin).sub(jc);let r=t.distanceTo(e)*.5,o=-this.direction.dot(aa),a=la.dot(this.direction),l=-la.dot(aa),c=la.lengthSq(),h=Math.abs(1-o*o),f,u,d,_;if(h>0)if(f=o*l-a,u=o*a-l,_=r*h,f>=0)if(u>=-_)if(u<=_){let S=1/h;f*=S,u*=S,d=f*(f+o*u+2*a)+u*(o*f+u+2*l)+c}else u=r,f=Math.max(0,-(o*u+a)),d=-f*f+u*(u+2*l)+c;else u=-r,f=Math.max(0,-(o*u+a)),d=-f*f+u*(u+2*l)+c;else u<=-_?(f=Math.max(0,-(-o*r+a)),u=f>0?-r:Math.min(Math.max(-r,-l),r),d=-f*f+u*(u+2*l)+c):u<=_?(f=0,u=Math.min(Math.max(-r,-l),r),d=u*(u+2*l)+c):(f=Math.max(0,-(o*r+a)),u=f>0?r:Math.min(Math.max(-r,-l),r),d=-f*f+u*(u+2*l)+c);else u=o>0?-r:r,f=Math.max(0,-(o*u+a)),d=-f*f+u*(u+2*l)+c;return i&&i.copy(this.origin).addScaledVector(this.direction,f),s&&s.copy(jc).addScaledVector(aa,u),d}intersectSphere(t,e){if(t.radius<0)return null;bi.subVectors(t.center,this.origin);let i=bi.dot(this.direction),s=bi.dot(bi)-i*i,r=t.radius*t.radius;if(s>r)return null;let o=Math.sqrt(r-s),a=i-o,l=i+o;return l<0?null:a<0?this.at(l,e):this.at(a,e)}intersectsSphere(t){return t.radius<0?!1:this.distanceSqToPoint(t.center)<=t.radius*t.radius}distanceToPlane(t){let e=t.normal.dot(this.direction);if(e===0)return t.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(t.normal)+t.constant)/e;return i>=0?i:null}intersectPlane(t,e){let i=this.distanceToPlane(t);return i===null?null:this.at(i,e)}intersectsPlane(t){let e=t.distanceToPoint(this.origin);return e===0||t.normal.dot(this.direction)*e<0}intersectBox(t,e){let i,s,r,o,a,l,c=1/this.direction.x,h=1/this.direction.y,f=1/this.direction.z,u=this.origin;return c>=0?(i=(t.min.x-u.x)*c,s=(t.max.x-u.x)*c):(i=(t.max.x-u.x)*c,s=(t.min.x-u.x)*c),h>=0?(r=(t.min.y-u.y)*h,o=(t.max.y-u.y)*h):(r=(t.max.y-u.y)*h,o=(t.min.y-u.y)*h),i>o||r>s||((r>i||isNaN(i))&&(i=r),(o<s||isNaN(s))&&(s=o),f>=0?(a=(t.min.z-u.z)*f,l=(t.max.z-u.z)*f):(a=(t.max.z-u.z)*f,l=(t.min.z-u.z)*f),i>l||a>s)||((a>i||i!==i)&&(i=a),(l<s||s!==s)&&(s=l),s<0)?null:this.at(i>=0?i:s,e)}intersectsBox(t){return this.intersectBox(t,bi)!==null}intersectTriangle(t,e,i,s,r){let o=this.origin,a=this.direction,l=a.x,c=a.y,h=a.z,f=t.x-o.x,u=t.y-o.y,d=t.z-o.z,_=e.x-o.x,S=e.y-o.y,m=e.z-o.z,g=i.x-o.x,x=i.y-o.y,w=i.z-o.z,M=Math.abs(l),C=Math.abs(c),T=Math.abs(h),p,v,A,E,R,O,H,N,D,U,I,k;if(M>=C&&M>=T?(A=l,O=f,D=_,k=g,l>=0?(p=c,v=h,E=u,R=d,H=S,N=m,U=x,I=w):(p=h,v=c,E=d,R=u,H=m,N=S,U=w,I=x)):C>=T?(A=c,O=u,D=S,k=x,c>=0?(p=h,v=l,E=d,R=f,H=m,N=_,U=w,I=g):(p=l,v=h,E=f,R=d,H=_,N=m,U=g,I=w)):(A=h,O=d,D=m,k=w,h>=0?(p=l,v=c,E=f,R=u,H=_,N=S,U=g,I=x):(p=c,v=l,E=u,R=f,H=S,N=_,U=x,I=g)),A===0)return null;let V=p/A,K=v/A,at=1/A,_t=E-V*O,Nt=R-K*O,j=H-V*D,wt=N-K*D,It=U-V*k,Vt=I-K*k,Et=It*wt-Vt*j,Ot=_t*Vt-Nt*It,xe=j*Nt-wt*_t;if(s){if(Et<0||Ot<0||xe<0)return null}else if((Et<0||Ot<0||xe<0)&&(Et>0||Ot>0||xe>0))return null;let $t=Et+Ot+xe;if($t===0)return null;let te=at*(Et*O+Ot*D+xe*k);return($t>0?te<0:te>0)?null:this.at(te/$t,r)}applyMatrix4(t){return this.origin.applyMatrix4(t),this.direction.transformDirection(t),this}equals(t){return t.origin.equals(this.origin)&&t.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Yi=class extends Ai{constructor(t){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new ce(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.combine=ol,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.fog=t.fog,this}},ef=new De,gs=new qr,ca=new qi,nf=new W,ha=new W,ua=new W,fa=new W,th=new W,da=new W,sf=new W,pa=new W,Ae=class extends Je{constructor(t=new an,e=new Yi){super(),this.isMesh=!0,this.type="Mesh",this.geometry=t,this.material=e,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(t,e){return super.copy(t,e),t.morphTargetInfluences!==void 0?this.morphTargetInfluences=t.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,t.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},t.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(t.material)?t.material.slice():t.material,this.geometry=t.geometry,this}updateMorphTargets(){let e=this.geometry.morphAttributes,i=Object.keys(e);if(i.length>0){let s=e[i[0]];if(s!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let r=0,o=s.length;r<o;r++){let a=s[r].name||String(r);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=r}}}}getVertexPosition(t,e){let i=this.geometry,s=i.attributes.position,r=i.morphAttributes.position,o=i.morphTargetsRelative;e.fromBufferAttribute(s,t);let a=this.morphTargetInfluences;if(r&&a){da.set(0,0,0);for(let l=0,c=r.length;l<c;l++){let h=a[l],f=r[l];h!==0&&(th.fromBufferAttribute(f,t),o?da.addScaledVector(th,h):da.addScaledVector(th.sub(e),h))}e.add(da)}return e}intersectsFrustum(t){return t.intersectsObject(this)}raycast(t,e){let i=this.geometry,s=this.material,r=this.matrixWorld;s!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),ca.copy(i.boundingSphere),ca.applyMatrix4(r),gs.copy(t.ray).recast(t.near),!(ca.containsPoint(gs.origin)===!1&&(gs.intersectSphere(ca,nf)===null||gs.origin.distanceToSquared(nf)>(t.far-t.near)**2))&&(ef.copy(r).invert(),gs.copy(t.ray).applyMatrix4(ef),!(i.boundingBox!==null&&gs.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(t,e,gs)))}_computeIntersections(t,e,i){let s,r=this.geometry,o=this.material,a=r.index,l=r.attributes.position,c=r.attributes.uv,h=r.attributes.uv1,f=r.attributes.normal,u=r.groups,d=r.drawRange;if(a!==null)if(Array.isArray(o))for(let _=0,S=u.length;_<S;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,d.start),w=Math.min(a.count,Math.min(m.start+m.count,d.start+d.count));for(let M=x,C=w;M<C;M+=3){let T=a.getX(M),p=a.getX(M+1),v=a.getX(M+2);s=ma(this,g,t,i,c,h,f,T,p,v),s&&(s.faceIndex=Math.floor(M/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,d.start),S=Math.min(a.count,d.start+d.count);for(let m=_,g=S;m<g;m+=3){let x=a.getX(m),w=a.getX(m+1),M=a.getX(m+2);s=ma(this,o,t,i,c,h,f,x,w,M),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}else if(l!==void 0)if(Array.isArray(o))for(let _=0,S=u.length;_<S;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,d.start),w=Math.min(l.count,Math.min(m.start+m.count,d.start+d.count));for(let M=x,C=w;M<C;M+=3){let T=M,p=M+1,v=M+2;s=ma(this,g,t,i,c,h,f,T,p,v),s&&(s.faceIndex=Math.floor(M/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,d.start),S=Math.min(l.count,d.start+d.count);for(let m=_,g=S;m<g;m+=3){let x=m,w=m+1,M=m+2;s=ma(this,o,t,i,c,h,f,x,w,M),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}}};function mm(n,t,e,i,s,r,o,a){let l;if(t.side===ln?l=i.intersectTriangle(o,r,s,!0,a):l=i.intersectTriangle(s,r,o,t.side===es,a),l===null)return null;pa.copy(a),pa.applyMatrix4(n.matrixWorld);let c=e.ray.origin.distanceTo(pa);return c<e.near||c>e.far?null:{distance:c,point:pa.clone(),object:n}}function ma(n,t,e,i,s,r,o,a,l,c){n.getVertexPosition(a,ha),n.getVertexPosition(l,ua),n.getVertexPosition(c,fa);let h=mm(n,t,e,i,ha,ua,fa,sf);if(h){let f=new W;Xi.getBarycoord(sf,ha,ua,fa,f),s&&(h.uv=Xi.getInterpolatedAttribute(s,a,l,c,f,new xt)),r&&(h.uv1=Xi.getInterpolatedAttribute(r,a,l,c,f,new xt)),o&&(h.normal=Xi.getInterpolatedAttribute(o,a,l,c,f,new W),h.normal.dot(i.direction)>0&&h.normal.multiplyScalar(-1));let u={a,b:l,c,normal:new W,materialIndex:0};Xi.getNormal(ha,ua,fa,u.normal),h.face=u,h.barycoord=f}return h}var Yr=class extends vn{constructor(t=null,e=1,i=1,s,r,o,a,l,c=nn,h=nn,f,u){super(null,o,a,l,c,h,s,r,f,u),this.isDataTexture=!0,this.image={data:t,width:e,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var $r=class extends Yn{constructor(t,e,i,s=1){super(t,e,i),this.isInstancedBufferAttribute=!0,this.meshPerAttribute=s}copy(t){return super.copy(t),this.meshPerAttribute=t.meshPerAttribute,this}toJSON(){let t=super.toJSON();return t.meshPerAttribute=this.meshPerAttribute,t.isInstancedBufferAttribute=!0,t}},$s=new De,rf=new De,ga=[],of=new ci,gm=new De,Nr=new Ae,Ur=new qi,vs=class extends Ae{constructor(t,e,i){super(t,e),this.isInstancedMesh=!0,this.instanceMatrix=new $r(new Float32Array(i*16),16),this.instanceColor=null,this.morphTexture=null,this.count=i,this.boundingBox=null,this.boundingSphere=null;for(let s=0;s<i;s++)this.setMatrixAt(s,gm)}computeBoundingBox(){let t=this.geometry,e=this.count;this.boundingBox===null&&(this.boundingBox=new ci),t.boundingBox===null&&t.computeBoundingBox(),this.boundingBox.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,$s),of.copy(t.boundingBox).applyMatrix4($s),this.boundingBox.union(of)}computeBoundingSphere(){let t=this.geometry,e=this.count;this.boundingSphere===null&&(this.boundingSphere=new qi),t.boundingSphere===null&&t.computeBoundingSphere(),this.boundingSphere.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,$s),Ur.copy(t.boundingSphere).applyMatrix4($s),this.boundingSphere.union(Ur)}copy(t,e){return super.copy(t,e),this.instanceMatrix.copy(t.instanceMatrix),this.morphTexture=t.morphTexture!==null?t.morphTexture.clone():null,this.instanceColor=t.instanceColor!==null?t.instanceColor.clone():null,this.count=t.count,this.boundingBox=t.boundingBox!==null?t.boundingBox.clone():null,this.boundingSphere=t.boundingSphere!==null?t.boundingSphere.clone():null,this}getColorAt(t,e){return this.instanceColor===null?e.setRGB(1,1,1):e.fromArray(this.instanceColor.array,t*3)}getMatrixAt(t,e){return e.fromArray(this.instanceMatrix.array,t*16)}getMorphAt(t,e){let i=e.morphTargetInfluences,s=this.morphTexture.source.data.data,r=i.length+1,o=t*r+1;for(let a=0;a<i.length;a++)i[a]=s[o+a]}raycast(t,e){let i=this.matrixWorld,s=this.count;if(Nr.geometry=this.geometry,Nr.material=this.material,Nr.material!==void 0&&(this.boundingSphere===null&&this.computeBoundingSphere(),Ur.copy(this.boundingSphere),Ur.applyMatrix4(i),t.ray.intersectsSphere(Ur)!==!1))for(let r=0;r<s;r++){this.getMatrixAt(r,$s),rf.multiplyMatrices(i,$s),Nr.matrixWorld=rf,Nr.raycast(t,ga);for(let o=0,a=ga.length;o<a;o++){let l=ga[o];l.instanceId=r,l.object=this,e.push(l)}ga.length=0}}setColorAt(t,e){return this.instanceColor===null&&(this.instanceColor=new $r(new Float32Array(this.instanceMatrix.count*3).fill(1),3)),e.toArray(this.instanceColor.array,t*3),this}setMatrixAt(t,e){return e.toArray(this.instanceMatrix.array,t*16),this}setMorphAt(t,e){let i=e.morphTargetInfluences,s=i.length+1;this.morphTexture===null&&(this.morphTexture=new Yr(new Float32Array(s*this.count),s,this.count,dl,zn));let r=this.morphTexture.source.data.data,o=0;for(let c=0;c<i.length;c++)o+=i[c];let a=this.geometry.morphTargetsRelative?1:1-o,l=s*t;return r[l]=a,r.set(i,l+1),this}updateMorphTargets(){}dispose(){super.dispose(),this.instanceMatrix.dispose(),this.instanceColor!==null&&this.instanceColor.dispose(),this.morphTexture!==null&&(this.morphTexture.dispose(),this.morphTexture=null)}},_s=new qi,_m=new xt(.5,.5),_a=new W,$i=class{constructor(t=new An,e=new An,i=new An,s=new An,r=new An,o=new An){this.planes=[t,e,i,s,r,o]}set(t,e,i,s,r,o){let a=this.planes;return a[0].copy(t),a[1].copy(e),a[2].copy(i),a[3].copy(s),a[4].copy(r),a[5].copy(o),this}copy(t){let e=this.planes;for(let i=0;i<6;i++)e[i].copy(t.planes[i]);return this}setFromProjectionMatrix(t,e=Bn,i=!1){let s=this.planes,r=t.elements,o=r[0],a=r[1],l=r[2],c=r[3],h=r[4],f=r[5],u=r[6],d=r[7],_=r[8],S=r[9],m=r[10],g=r[11],x=r[12],w=r[13],M=r[14],C=r[15];if(s[0].setComponents(c-o,d-h,g-_,C-x).normalize(),s[1].setComponents(c+o,d+h,g+_,C+x).normalize(),s[2].setComponents(c+a,d+f,g+S,C+w).normalize(),s[3].setComponents(c-a,d-f,g-S,C-w).normalize(),i)s[4].setComponents(l,u,m,M).normalize(),s[5].setComponents(c-l,d-u,g-m,C-M).normalize();else if(s[4].setComponents(c-l,d-u,g-m,C-M).normalize(),e===Bn)s[5].setComponents(c+l,d+u,g+m,C+M).normalize();else if(e===er)s[5].setComponents(l,u,m,M).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+e);return this}intersectsObject(t){if(t.boundingSphere!==void 0)t.boundingSphere===null&&t.computeBoundingSphere(),_s.copy(t.boundingSphere).applyMatrix4(t.matrixWorld);else{let e=t.geometry;e.boundingSphere===null&&e.computeBoundingSphere(),_s.copy(e.boundingSphere).applyMatrix4(t.matrixWorld)}return this.intersectsSphere(_s)}intersectsSprite(t){_s.center.set(0,0,0);let e=_m.distanceTo(t.center);return _s.radius=.7071067811865476+e,_s.applyMatrix4(t.matrixWorld),this.intersectsSphere(_s)}intersectsSphere(t){let e=this.planes,i=t.center,s=-t.radius;for(let r=0;r<6;r++)if(e[r].distanceToPoint(i)<s)return!1;return!0}intersectsBox(t){let e=this.planes;for(let i=0;i<6;i++){let s=e[i];if(_a.x=s.normal.x>0?t.max.x:t.min.x,_a.y=s.normal.y>0?t.max.y:t.min.y,_a.z=s.normal.z>0?t.max.z:t.min.z,s.distanceToPoint(_a)<0)return!1}return!0}containsPoint(t){let e=this.planes;for(let i=0;i<6;i++)if(e[i].distanceToPoint(t)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}},af=new De,Ba=class n{constructor(){this.coordinateSystem=Bn,this._frustums=[],this._count=0}setFromArrayCamera(t){let e=t.cameras,i=this._frustums;for(let s=0;s<e.length;s++){let r=e[s];af.multiplyMatrices(r.projectionMatrix,r.matrixWorldInverse),i[s]===void 0&&(i[s]=new $i),i[s].setFromProjectionMatrix(af,r.coordinateSystem,r.reversedDepth)}return this._count=e.length,this}getFrustum(t){return this._frustums[t]}intersectsObject(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsObject(t))return!0;return!1}intersectsSprite(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSprite(t))return!0;return!1}intersectsSphere(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSphere(t))return!0;return!1}intersectsBox(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsBox(t))return!0;return!1}containsPoint(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].containsPoint(t))return!0;return!1}copy(t){this.coordinateSystem=t.coordinateSystem;let e=this._frustums,i=t._frustums;for(let s=0;s<t._count;s++)e[s]===void 0&&(e[s]=new $i),e[s].copy(i[s]);return this._count=t._count,this}clone(){return new n().copy(this)}};var Zr=class extends vn{constructor(t=[],e=Ts,i,s,r,o,a,l,c,h){super(t,e,i,s,r,o,a,l,c,h),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(t){this.image=t}},or=class extends vn{constructor(t,e,i,s,r,o,a,l,c){super(t,e,i,s,r,o,a,l,c),this.isCanvasTexture=!0,this.needsUpdate=!0}};var Ri=class extends vn{constructor(t,e,i=Zn,s,r,o,a=nn,l=nn,c,h=Ei,f=1){if(h!==Ei&&h!==Ii)throw new Error("THREE.DepthTexture: format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let u={width:t,height:e,depth:f};super(u,s,r,o,a,l,h,i,c),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(t){return super.copy(t),this.source=new ir(Object.assign({},t.image)),this.compareFunction=t.compareFunction,this}toJSON(t){let e=super.toJSON(t);return e.compareFunction=this.compareFunction,e}},Jr=class extends Ri{constructor(t,e=Zn,i=Ts,s,r,o=nn,a=nn,l,c=Ei){let h={width:t,height:t,depth:1},f=[h,h,h,h,h,h];super(t,t,e,i,s,r,o,a,l,c),this.image=f,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(t){this.image=t}},Kr=class extends vn{constructor(t=null){super(),this.sourceTexture=t,this.isExternalTexture=!0}copy(t){return super.copy(t),this.sourceTexture=t.sourceTexture,this}},$n=class n extends an{constructor(t=1,e=1,i=1,s=1,r=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:t,height:e,depth:i,widthSegments:s,heightSegments:r,depthSegments:o};let a=this;s=Math.floor(s),r=Math.floor(r),o=Math.floor(o);let l=[],c=[],h=[],f=[],u=0,d=0;_("z","y","x",-1,-1,i,e,t,o,r,0),_("z","y","x",1,-1,i,e,-t,o,r,1),_("x","z","y",1,1,t,i,e,s,o,2),_("x","z","y",1,-1,t,i,-e,s,o,3),_("x","y","z",1,-1,t,e,i,s,r,4),_("x","y","z",-1,-1,t,e,-i,s,r,5),this.setIndex(l),this.setAttribute("position",new Te(c,3)),this.setAttribute("normal",new Te(h,3)),this.setAttribute("uv",new Te(f,2));function _(S,m,g,x,w,M,C,T,p,v,A){let E=M/p,R=C/v,O=M/2,H=C/2,N=T/2,D=p+1,U=v+1,I=0,k=0,V=new W;for(let K=0;K<U;K++){let at=K*R-H;for(let _t=0;_t<D;_t++){let Nt=_t*E-O;V[S]=Nt*x,V[m]=at*w,V[g]=N,c.push(V.x,V.y,V.z),V[S]=0,V[m]=0,V[g]=T>0?1:-1,h.push(V.x,V.y,V.z),f.push(_t/p),f.push(1-K/v),I+=1}}for(let K=0;K<v;K++)for(let at=0;at<p;at++){let _t=u+at+D*K,Nt=u+at+D*(K+1),j=u+(at+1)+D*(K+1),wt=u+(at+1)+D*K;l.push(_t,Nt,wt),l.push(Nt,j,wt),k+=6}a.addGroup(d,k,A),d+=k,u+=I}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.depth,t.widthSegments,t.heightSegments,t.depthSegments)}};var Ms=class n extends an{constructor(t=1,e=32,i=0,s=Math.PI*2){super(),this.type="CircleGeometry",this.parameters={radius:t,segments:e,thetaStart:i,thetaLength:s},e=Math.max(3,e);let r=[],o=[],a=[],l=[],c=new W,h=new xt;o.push(0,0,0),a.push(0,0,1),l.push(.5,.5);for(let f=0,u=3;f<=e;f++,u+=3){let d=i+f/e*s;c.x=t*Math.cos(d),c.y=t*Math.sin(d),o.push(c.x,c.y,c.z),a.push(0,0,1),h.x=(o[u]/t+1)/2,h.y=(o[u+1]/t+1)/2,l.push(h.x,h.y)}for(let f=1;f<=e;f++)r.push(f,f+1,0);this.setIndex(r),this.setAttribute("position",new Te(o,3)),this.setAttribute("normal",new Te(a,3)),this.setAttribute("uv",new Te(l,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.segments,t.thetaStart,t.thetaLength)}},Qr=class n extends an{constructor(t=1,e=1,i=1,s=32,r=1,o=!1,a=0,l=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:t,radiusBottom:e,height:i,radialSegments:s,heightSegments:r,openEnded:o,thetaStart:a,thetaLength:l};let c=this;s=Math.floor(s),r=Math.floor(r);let h=[],f=[],u=[],d=[],_=0,S=[],m=i/2,g=0;x(),o===!1&&(t>0&&w(!0),e>0&&w(!1)),this.setIndex(h),this.setAttribute("position",new Te(f,3)),this.setAttribute("normal",new Te(u,3)),this.setAttribute("uv",new Te(d,2));function x(){let M=new W,C=new W,T=0,p=(e-t)/i;for(let v=0;v<=r;v++){let A=[],E=v/r,R=E*(e-t)+t;for(let O=0;O<=s;O++){let H=O/s,N=H*l+a,D=Math.sin(N),U=Math.cos(N);C.x=R*D,C.y=-E*i+m,C.z=R*U,f.push(C.x,C.y,C.z),M.set(D,p,U).normalize(),u.push(M.x,M.y,M.z),d.push(H,1-E),A.push(_++)}S.push(A)}for(let v=0;v<s;v++)for(let A=0;A<r;A++){let E=S[A][v],R=S[A+1][v],O=S[A+1][v+1],H=S[A][v+1];(t>0||A!==0)&&(h.push(E,R,H),T+=3),(e>0||A!==r-1)&&(h.push(R,O,H),T+=3)}c.addGroup(g,T,0),g+=T}function w(M){let C=_,T=new xt,p=new W,v=0,A=M===!0?t:e,E=M===!0?1:-1;for(let O=1;O<=s;O++)f.push(0,m*E,0),u.push(0,E,0),d.push(.5,.5),_++;let R=_;for(let O=0;O<=s;O++){let N=O/s*l+a,D=Math.cos(N),U=Math.sin(N);p.x=A*U,p.y=m*E,p.z=A*D,f.push(p.x,p.y,p.z),u.push(0,E,0),T.x=D*.5+.5,T.y=U*.5*E+.5,d.push(T.x,T.y),_++}for(let O=0;O<s;O++){let H=C+O,N=R+O;M===!0?h.push(N,N+1,H):h.push(N+1,N,H),v+=3}c.addGroup(g,v,M===!0?1:2),g+=v}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radiusTop,t.radiusBottom,t.height,t.radialSegments,t.heightSegments,t.openEnded,t.thetaStart,t.thetaLength)}};var Cn=class{constructor(){this.type="Curve",this.arcLengthDivisions=200,this.needsUpdate=!1,this.cacheArcLengths=null}getPoint(){jt("Curve: .getPoint() not implemented.")}getPointAt(t,e){let i=this.getUtoTmapping(t);return this.getPoint(i,e)}getPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return e}getSpacedPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPointAt(i/t));return e}getLength(){let t=this.getLengths();return t[t.length-1]}getLengths(t=this.arcLengthDivisions){if(this.cacheArcLengths&&this.cacheArcLengths.length===t+1&&!this.needsUpdate)return this.cacheArcLengths;this.needsUpdate=!1;let e=[],i,s=this.getPoint(0),r=0;e.push(0);for(let o=1;o<=t;o++)i=this.getPoint(o/t),r+=i.distanceTo(s),e.push(r),s=i;return this.cacheArcLengths=e,e}updateArcLengths(){this.needsUpdate=!0,this.getLengths()}getUtoTmapping(t,e=null){let i=this.getLengths(),s=0,r=i.length,o;e?o=e:o=t*i[r-1];let a=0,l=r-1,c;for(;a<=l;)if(s=Math.floor(a+(l-a)/2),c=i[s]-o,c<0)a=s+1;else if(c>0)l=s-1;else{l=s;break}if(s=l,i[s]===o)return s/(r-1);let h=i[s],u=i[s+1]-h,d=(o-h)/u;return(s+d)/(r-1)}getTangent(t,e){let s=t-1e-4,r=t+1e-4;s<0&&(s=0),r>1&&(r=1);let o=this.getPoint(s),a=this.getPoint(r),l=e||(o.isVector2?new xt:new W);return l.copy(a).sub(o).normalize(),l}getTangentAt(t,e){let i=this.getUtoTmapping(t);return this.getTangent(i,e)}computeFrenetFrames(t,e=!1){let i=new W,s=[],r=[],o=[],a=new W,l=new De;for(let d=0;d<=t;d++){let _=d/t;s[d]=this.getTangentAt(_,new W)}r[0]=new W,o[0]=new W;let c=Number.MAX_VALUE,h=Math.abs(s[0].x),f=Math.abs(s[0].y),u=Math.abs(s[0].z);h<=c&&(c=h,i.set(1,0,0)),f<=c&&(c=f,i.set(0,1,0)),u<=c&&i.set(0,0,1),a.crossVectors(s[0],i).normalize(),r[0].crossVectors(s[0],a),o[0].crossVectors(s[0],r[0]);for(let d=1;d<=t;d++){if(r[d]=r[d-1].clone(),o[d]=o[d-1].clone(),a.crossVectors(s[d-1],s[d]),a.length()>Number.EPSILON){a.normalize();let _=Math.acos(_e(s[d-1].dot(s[d]),-1,1));r[d].applyMatrix4(l.makeRotationAxis(a,_))}o[d].crossVectors(s[d],r[d])}if(e===!0){let d=Math.acos(_e(r[0].dot(r[t]),-1,1));d/=t,s[0].dot(a.crossVectors(r[0],r[t]))>0&&(d=-d);for(let _=1;_<=t;_++)r[_].applyMatrix4(l.makeRotationAxis(s[_],d*_)),o[_].crossVectors(s[_],r[_])}return{tangents:s,normals:r,binormals:o}}clone(){return new this.constructor().copy(this)}copy(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}toJSON(){let t={metadata:{version:4.7,type:"Curve",generator:"Curve.toJSON"}};return t.arcLengthDivisions=this.arcLengthDivisions,t.type=this.type,t}fromJSON(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}},ar=class extends Cn{constructor(t=0,e=0,i=1,s=1,r=0,o=Math.PI*2,a=!1,l=0){super(),this.isEllipseCurve=!0,this.type="EllipseCurve",this.aX=t,this.aY=e,this.xRadius=i,this.yRadius=s,this.aStartAngle=r,this.aEndAngle=o,this.aClockwise=a,this.aRotation=l}getPoint(t,e=new xt){let i=e,s=Math.PI*2,r=this.aEndAngle-this.aStartAngle,o=Math.abs(r)<Number.EPSILON;for(;r<0;)r+=s;for(;r>s;)r-=s;r<Number.EPSILON&&(o?r=0:r=s),this.aClockwise===!0&&!o&&(r===s?r=-s:r=r-s);let a=this.aStartAngle+t*r,l=this.aX+this.xRadius*Math.cos(a),c=this.aY+this.yRadius*Math.sin(a);if(this.aRotation!==0){let h=Math.cos(this.aRotation),f=Math.sin(this.aRotation),u=l-this.aX,d=c-this.aY;l=u*h-d*f+this.aX,c=u*f+d*h+this.aY}return i.set(l,c)}copy(t){return super.copy(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}toJSON(){let t=super.toJSON();return t.aX=this.aX,t.aY=this.aY,t.xRadius=this.xRadius,t.yRadius=this.yRadius,t.aStartAngle=this.aStartAngle,t.aEndAngle=this.aEndAngle,t.aClockwise=this.aClockwise,t.aRotation=this.aRotation,t}fromJSON(t){return super.fromJSON(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}},ka=class extends ar{constructor(t,e,i,s,r,o){super(t,e,i,i,s,r,o),this.isArcCurve=!0,this.type="ArcCurve"}};function Vh(){let n=0,t=0,e=0,i=0;function s(r,o,a,l){n=r,t=a,e=-3*r+3*o-2*a-l,i=2*r-2*o+a+l}return{initCatmullRom:function(r,o,a,l,c){s(o,a,c*(a-r),c*(l-o))},initNonuniformCatmullRom:function(r,o,a,l,c,h,f){let u=(o-r)/c-(a-r)/(c+h)+(a-o)/h,d=(a-o)/h-(l-o)/(h+f)+(l-a)/f;u*=h,d*=h,s(o,a,u,d)},calc:function(r){let o=r*r,a=o*r;return n+t*r+e*o+i*a}}}var lf=new W,cf=new W,eh=new Vh,nh=new Vh,ih=new Vh,za=class extends Cn{constructor(t=[],e=!1,i="centripetal",s=.5){super(),this.isCatmullRomCurve3=!0,this.type="CatmullRomCurve3",this.points=t,this.closed=e,this.curveType=i,this.tension=s}getPoint(t,e=new W){let i=e,s=this.points,r=s.length,o=(r-(this.closed?0:1))*t,a=Math.floor(o),l=o-a;this.closed?a+=a>0?0:(Math.floor(Math.abs(a)/r)+1)*r:l===0&&a===r-1&&(a=r-2,l=1);let c,h;this.closed||a>0?c=s[(a-1)%r]:(cf.subVectors(s[0],s[1]).add(s[0]),c=cf);let f=s[a%r],u=s[(a+1)%r];if(this.closed||a+2<r?h=s[(a+2)%r]:(lf.subVectors(s[r-1],s[r-2]).add(s[r-1]),h=lf),this.curveType==="centripetal"||this.curveType==="chordal"){let d=this.curveType==="chordal"?.5:.25,_=Math.pow(c.distanceToSquared(f),d),S=Math.pow(f.distanceToSquared(u),d),m=Math.pow(u.distanceToSquared(h),d);S<1e-4&&(S=1),_<1e-4&&(_=S),m<1e-4&&(m=S),eh.initNonuniformCatmullRom(c.x,f.x,u.x,h.x,_,S,m),nh.initNonuniformCatmullRom(c.y,f.y,u.y,h.y,_,S,m),ih.initNonuniformCatmullRom(c.z,f.z,u.z,h.z,_,S,m)}else this.curveType==="catmullrom"&&(eh.initCatmullRom(c.x,f.x,u.x,h.x,this.tension),nh.initCatmullRom(c.y,f.y,u.y,h.y,this.tension),ih.initCatmullRom(c.z,f.z,u.z,h.z,this.tension));return i.set(eh.calc(l),nh.calc(l),ih.calc(l)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t.closed=this.closed,t.curveType=this.curveType,t.tension=this.tension,t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new W().fromArray(s))}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}};function hf(n,t,e,i,s){let r=(i-t)*.5,o=(s-e)*.5,a=n*n,l=n*a;return(2*e-2*i+r+o)*l+(-3*e+3*i-2*r-o)*a+r*n+e}function xm(n,t){let e=1-n;return e*e*t}function ym(n,t){return 2*(1-n)*n*t}function vm(n,t){return n*n*t}function Or(n,t,e,i){return xm(n,t)+ym(n,e)+vm(n,i)}function Mm(n,t){let e=1-n;return e*e*e*t}function Sm(n,t){let e=1-n;return 3*e*e*n*t}function bm(n,t){return 3*(1-n)*n*n*t}function wm(n,t){return n*n*n*t}function Br(n,t,e,i,s){return Mm(n,t)+Sm(n,e)+bm(n,i)+wm(n,s)}var jr=class extends Cn{constructor(t=new xt,e=new xt,i=new xt,s=new xt){super(),this.isCubicBezierCurve=!0,this.type="CubicBezierCurve",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new xt){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Br(t,s.x,r.x,o.x,a.x),Br(t,s.y,r.y,o.y,a.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},Ha=class extends Cn{constructor(t=new W,e=new W,i=new W,s=new W){super(),this.isCubicBezierCurve3=!0,this.type="CubicBezierCurve3",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new W){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Br(t,s.x,r.x,o.x,a.x),Br(t,s.y,r.y,o.y,a.y),Br(t,s.z,r.z,o.z,a.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},to=class extends Cn{constructor(t=new xt,e=new xt){super(),this.isLineCurve=!0,this.type="LineCurve",this.v1=t,this.v2=e}getPoint(t,e=new xt){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new xt){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},Ga=class extends Cn{constructor(t=new W,e=new W){super(),this.isLineCurve3=!0,this.type="LineCurve3",this.v1=t,this.v2=e}getPoint(t,e=new W){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new W){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},eo=class extends Cn{constructor(t=new xt,e=new xt,i=new xt){super(),this.isQuadraticBezierCurve=!0,this.type="QuadraticBezierCurve",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new xt){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(Or(t,s.x,r.x,o.x),Or(t,s.y,r.y,o.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},Va=class extends Cn{constructor(t=new W,e=new W,i=new W){super(),this.isQuadraticBezierCurve3=!0,this.type="QuadraticBezierCurve3",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new W){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(Or(t,s.x,r.x,o.x),Or(t,s.y,r.y,o.y),Or(t,s.z,r.z,o.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},no=class extends Cn{constructor(t=[]){super(),this.isSplineCurve=!0,this.type="SplineCurve",this.points=t}getPoint(t,e=new xt){let i=e,s=this.points,r=(s.length-1)*t,o=Math.floor(r),a=r-o,l=s[o===0?o:o-1],c=s[o],h=s[o>s.length-2?s.length-1:o+1],f=s[o>s.length-3?s.length-1:o+2];return i.set(hf(a,l.x,c.x,h.x,f.x),hf(a,l.y,c.y,h.y,f.y)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new xt().fromArray(s))}return this}},ch=Object.freeze({__proto__:null,ArcCurve:ka,CatmullRomCurve3:za,CubicBezierCurve:jr,CubicBezierCurve3:Ha,EllipseCurve:ar,LineCurve:to,LineCurve3:Ga,QuadraticBezierCurve:eo,QuadraticBezierCurve3:Va,SplineCurve:no}),Wa=class extends Cn{constructor(){super(),this.type="CurvePath",this.curves=[],this.autoClose=!1,this.cacheLengths=null}add(t){this.curves.push(t)}closePath(){let t=this.curves[0].getPoint(0),e=this.curves[this.curves.length-1].getPoint(1);if(!t.equals(e)){let i=t.isVector2===!0?"LineCurve":"LineCurve3";this.curves.push(new ch[i](e,t))}return this}getPoint(t,e){let i=t*this.getLength(),s=this.getCurveLengths(),r=0;for(;r<s.length;){if(s[r]>=i){let o=s[r]-i,a=this.curves[r],l=a.getLength(),c=l===0?0:1-o/l;return a.getPointAt(c,e)}r++}return null}getLength(){let t=this.getCurveLengths();return t[t.length-1]}updateArcLengths(){this.needsUpdate=!0,this.cacheLengths=null,this.getCurveLengths()}getCurveLengths(){if(this.cacheLengths&&this.cacheLengths.length===this.curves.length)return this.cacheLengths;let t=[],e=0;for(let i=0,s=this.curves.length;i<s;i++)e+=this.curves[i].getLength(),t.push(e);return this.cacheLengths=t,t}getSpacedPoints(t=40){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return this.autoClose&&e.push(e[0]),e}getPoints(t=12){let e=[],i;for(let s=0,r=this.curves;s<r.length;s++){let o=r[s],a=o.isEllipseCurve?t*2:o.isLineCurve||o.isLineCurve3?1:o.isSplineCurve?t*o.points.length:t,l=o.getPoints(a);for(let c=0;c<l.length;c++){let h=l[c];i&&i.equals(h)||(e.push(h),i=h)}}return this.autoClose&&e.length>1&&!e[e.length-1].equals(e[0])&&e.push(e[0]),e}copy(t){super.copy(t),this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(s.clone())}return this.autoClose=t.autoClose,this.cacheLengths=null,this}toJSON(){let t=super.toJSON();t.autoClose=this.autoClose,t.curves=[];for(let e=0,i=this.curves.length;e<i;e++){let s=this.curves[e];t.curves.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.autoClose=t.autoClose,this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(new ch[s.type]().fromJSON(s))}return this.cacheLengths=null,this}},Zi=class extends Wa{constructor(t){super(),this.type="Path",this.currentPoint=new xt,t&&this.setFromPoints(t)}setFromPoints(t){this.moveTo(t[0].x,t[0].y);for(let e=1,i=t.length;e<i;e++)this.lineTo(t[e].x,t[e].y);return this}moveTo(t,e){return this.currentPoint.set(t,e),this}lineTo(t,e){let i=new to(this.currentPoint.clone(),new xt(t,e));return this.curves.push(i),this.currentPoint.set(t,e),this}quadraticCurveTo(t,e,i,s){let r=new eo(this.currentPoint.clone(),new xt(t,e),new xt(i,s));return this.curves.push(r),this.currentPoint.set(i,s),this}bezierCurveTo(t,e,i,s,r,o){let a=new jr(this.currentPoint.clone(),new xt(t,e),new xt(i,s),new xt(r,o));return this.curves.push(a),this.currentPoint.set(r,o),this}splineThru(t){let e=[this.currentPoint.clone()].concat(t),i=new no(e);return this.curves.push(i),this.currentPoint.copy(t[t.length-1]),this}arc(t,e,i,s,r,o){let a=this.currentPoint.x,l=this.currentPoint.y;return this.absarc(t+a,e+l,i,s,r,o),this}absarc(t,e,i,s,r,o){return this.absellipse(t,e,i,i,s,r,o),this}ellipse(t,e,i,s,r,o,a,l){let c=this.currentPoint.x,h=this.currentPoint.y;return this.absellipse(t+c,e+h,i,s,r,o,a,l),this}absellipse(t,e,i,s,r,o,a,l){let c=new ar(t,e,i,s,r,o,a,l);if(this.curves.length>0){let f=c.getPoint(0);f.equals(this.currentPoint)||this.lineTo(f.x,f.y)}this.curves.push(c);let h=c.getPoint(1);return this.currentPoint.copy(h),this}copy(t){return super.copy(t),this.currentPoint.copy(t.currentPoint),this}toJSON(){let t=super.toJSON();return t.currentPoint=this.currentPoint.toArray(),t}fromJSON(t){return super.fromJSON(t),this.currentPoint.fromArray(t.currentPoint),this}},Ji=class extends Zi{constructor(t){super(t),this.uuid=pr(),this.type="Shape",this.holes=[]}getPointsHoles(t){let e=[];for(let i=0,s=this.holes.length;i<s;i++)e[i]=this.holes[i].getPoints(t);return e}extractPoints(t){return{shape:this.getPoints(t),holes:this.getPointsHoles(t)}}copy(t){super.copy(t),this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.uuid=this.uuid,t.holes=[];for(let e=0,i=this.holes.length;e<i;e++){let s=this.holes[e];t.holes.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.uuid=t.uuid,this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(new Zi().fromJSON(s))}return this}};function Tm(n,t,e=2){let i=t&&t.length,s=i?t[0]*e:n.length,r=ld(n,0,s,e,!0),o=[];if(!r||r.next===r.prev)return o;let a,l,c;if(i&&(r=Pm(n,t,r,e)),n.length>80*e){a=n[0],l=n[1];let h=a,f=l;for(let u=e;u<s;u+=e){let d=n[u],_=n[u+1];d<a&&(a=d),_<l&&(l=_),d>h&&(h=d),_>f&&(f=_)}c=Math.max(h-a,f-l),c=c!==0?32767/c:0}return io(r,o,e,a,l,c,0),o}function ld(n,t,e,i,s){let r;if(s===Hm(n,t,e,i)>0)for(let o=t;o<e;o+=i)r=uf(o/i|0,n[o],n[o+1],r);else for(let o=e-i;o>=t;o-=i)r=uf(o/i|0,n[o],n[o+1],r);return r&&lr(r,r.next)&&(ro(r),r=r.next),r}function Ss(n,t){if(!n)return n;t||(t=n);let e=n,i;do if(i=!1,!e.steiner&&(lr(e,e.next)||Ve(e.prev,e,e.next)===0)){if(ro(e),e=t=e.prev,e===e.next)break;i=!0}else e=e.next;while(i||e!==t);return t}function io(n,t,e,i,s,r,o){if(!n)return;!o&&r&&Um(n,i,s,r);let a=n;for(;n.prev!==n.next;){let l=n.prev,c=n.next;if(r?Am(n,i,s,r):Em(n)){t.push(l.i,n.i,c.i),ro(n),n=c.next,a=c.next;continue}if(n=c,n===a){o?o===1?(n=Rm(Ss(n),t),io(n,t,e,i,s,r,2)):o===2&&Cm(n,t,e,i,s,r):io(Ss(n),t,e,i,s,r,1);break}}}function Em(n){let t=n.prev,e=n,i=n.next;if(Ve(t,e,i)>=0)return!1;let s=t.x,r=e.x,o=i.x,a=t.y,l=e.y,c=i.y,h=Math.min(s,r,o),f=Math.min(a,l,c),u=Math.max(s,r,o),d=Math.max(a,l,c),_=i.next;for(;_!==t;){if(_.x>=h&&_.x<=u&&_.y>=f&&_.y<=d&&Fr(s,a,r,l,o,c,_.x,_.y)&&Ve(_.prev,_,_.next)>=0)return!1;_=_.next}return!0}function Am(n,t,e,i){let s=n.prev,r=n,o=n.next;if(Ve(s,r,o)>=0)return!1;let a=s.x,l=r.x,c=o.x,h=s.y,f=r.y,u=o.y,d=Math.min(a,l,c),_=Math.min(h,f,u),S=Math.max(a,l,c),m=Math.max(h,f,u),g=hh(d,_,t,e,i),x=hh(S,m,t,e,i),w=n.prevZ,M=n.nextZ;for(;w&&w.z>=g&&M&&M.z<=x;){if(w.x>=d&&w.x<=S&&w.y>=_&&w.y<=m&&w!==s&&w!==o&&Fr(a,h,l,f,c,u,w.x,w.y)&&Ve(w.prev,w,w.next)>=0||(w=w.prevZ,M.x>=d&&M.x<=S&&M.y>=_&&M.y<=m&&M!==s&&M!==o&&Fr(a,h,l,f,c,u,M.x,M.y)&&Ve(M.prev,M,M.next)>=0))return!1;M=M.nextZ}for(;w&&w.z>=g;){if(w.x>=d&&w.x<=S&&w.y>=_&&w.y<=m&&w!==s&&w!==o&&Fr(a,h,l,f,c,u,w.x,w.y)&&Ve(w.prev,w,w.next)>=0)return!1;w=w.prevZ}for(;M&&M.z<=x;){if(M.x>=d&&M.x<=S&&M.y>=_&&M.y<=m&&M!==s&&M!==o&&Fr(a,h,l,f,c,u,M.x,M.y)&&Ve(M.prev,M,M.next)>=0)return!1;M=M.nextZ}return!0}function Rm(n,t){let e=n;do{let i=e.prev,s=e.next.next;!lr(i,s)&&hd(i,e,e.next,s)&&so(i,s)&&so(s,i)&&(t.push(i.i,e.i,s.i),ro(e),ro(e.next),e=n=s),e=e.next}while(e!==n);return Ss(e)}function Cm(n,t,e,i,s,r){let o=n;do{let a=o.next.next;for(;a!==o.prev;){if(o.i!==a.i&&Bm(o,a)){let l=ud(o,a);o=Ss(o,o.next),l=Ss(l,l.next),io(o,t,e,i,s,r,0),io(l,t,e,i,s,r,0);return}a=a.next}o=o.next}while(o!==n)}function Pm(n,t,e,i){let s=[];for(let r=0,o=t.length;r<o;r++){let a=t[r]*i,l=r<o-1?t[r+1]*i:n.length,c=ld(n,a,l,i,!1);c===c.next&&(c.steiner=!0),s.push(Om(c))}s.sort(Im);for(let r=0;r<s.length;r++)e=Lm(s[r],e);return e}function Im(n,t){let e=n.x-t.x;if(e===0&&(e=n.y-t.y,e===0)){let i=(n.next.y-n.y)/(n.next.x-n.x),s=(t.next.y-t.y)/(t.next.x-t.x);e=i-s}return e}function Lm(n,t){let e=Dm(n,t);if(!e)return t;let i=ud(e,n);return Ss(i,i.next),Ss(e,e.next)}function Dm(n,t){let e=t,i=n.x,s=n.y,r=-1/0,o;if(lr(n,e))return e;do{if(lr(n,e.next))return e.next;if(s<=e.y&&s>=e.next.y&&e.next.y!==e.y){let f=e.x+(s-e.y)*(e.next.x-e.x)/(e.next.y-e.y);if(f<=i&&f>r&&(r=f,o=e.x<e.next.x?e:e.next,f===i))return o}e=e.next}while(e!==t);if(!o)return null;let a=o,l=o.x,c=o.y,h=1/0;e=o;do{if(i>=e.x&&e.x>=l&&i!==e.x&&cd(s<c?i:r,s,l,c,s<c?r:i,s,e.x,e.y)){let f=Math.abs(s-e.y)/(i-e.x);so(e,n)&&(f<h||f===h&&(e.x>o.x||e.x===o.x&&Nm(o,e)))&&(o=e,h=f)}e=e.next}while(e!==a);return o}function Nm(n,t){return Ve(n.prev,n,t.prev)<0&&Ve(t.next,n,n.next)<0}function Um(n,t,e,i){let s=n;do s.z===0&&(s.z=hh(s.x,s.y,t,e,i)),s.prevZ=s.prev,s.nextZ=s.next,s=s.next;while(s!==n);s.prevZ.nextZ=null,s.prevZ=null,Fm(s)}function Fm(n){let t,e=1;do{let i=n,s;n=null;let r=null;for(t=0;i;){t++;let o=i,a=0;for(let c=0;c<e&&(a++,o=o.nextZ,!!o);c++);let l=e;for(;a>0||l>0&&o;)a!==0&&(l===0||!o||i.z<=o.z)?(s=i,i=i.nextZ,a--):(s=o,o=o.nextZ,l--),r?r.nextZ=s:n=s,s.prevZ=r,r=s;i=o}r.nextZ=null,e*=2}while(t>1);return n}function hh(n,t,e,i,s){return n=(n-e)*s|0,t=(t-i)*s|0,n=(n|n<<8)&16711935,n=(n|n<<4)&252645135,n=(n|n<<2)&858993459,n=(n|n<<1)&1431655765,t=(t|t<<8)&16711935,t=(t|t<<4)&252645135,t=(t|t<<2)&858993459,t=(t|t<<1)&1431655765,n|t<<1}function Om(n){let t=n,e=n;do(t.x<e.x||t.x===e.x&&t.y<e.y)&&(e=t),t=t.next;while(t!==n);return e}function cd(n,t,e,i,s,r,o,a){return(s-o)*(t-a)>=(n-o)*(r-a)&&(n-o)*(i-a)>=(e-o)*(t-a)&&(e-o)*(r-a)>=(s-o)*(i-a)}function Fr(n,t,e,i,s,r,o,a){return!(n===o&&t===a)&&cd(n,t,e,i,s,r,o,a)}function Bm(n,t){return n.next.i!==t.i&&n.prev.i!==t.i&&!km(n,t)&&(so(n,t)&&so(t,n)&&zm(n,t)&&(Ve(n.prev,n,t.prev)||Ve(n,t.prev,t))||lr(n,t)&&Ve(n.prev,n,n.next)>0&&Ve(t.prev,t,t.next)>0)}function Ve(n,t,e){return(t.y-n.y)*(e.x-t.x)-(t.x-n.x)*(e.y-t.y)}function lr(n,t){return n.x===t.x&&n.y===t.y}function hd(n,t,e,i){let s=ya(Ve(n,t,e)),r=ya(Ve(n,t,i)),o=ya(Ve(e,i,n)),a=ya(Ve(e,i,t));return!!(s!==r&&o!==a||s===0&&xa(n,e,t)||r===0&&xa(n,i,t)||o===0&&xa(e,n,i)||a===0&&xa(e,t,i))}function xa(n,t,e){return t.x<=Math.max(n.x,e.x)&&t.x>=Math.min(n.x,e.x)&&t.y<=Math.max(n.y,e.y)&&t.y>=Math.min(n.y,e.y)}function ya(n){return n>0?1:n<0?-1:0}function km(n,t){let e=n;do{if(e.i!==n.i&&e.next.i!==n.i&&e.i!==t.i&&e.next.i!==t.i&&hd(e,e.next,n,t))return!0;e=e.next}while(e!==n);return!1}function so(n,t){return Ve(n.prev,n,n.next)<0?Ve(n,t,n.next)>=0&&Ve(n,n.prev,t)>=0:Ve(n,t,n.prev)<0||Ve(n,n.next,t)<0}function zm(n,t){let e=n,i=!1,s=(n.x+t.x)/2,r=(n.y+t.y)/2;do e.y>r!=e.next.y>r&&e.next.y!==e.y&&s<(e.next.x-e.x)*(r-e.y)/(e.next.y-e.y)+e.x&&(i=!i),e=e.next;while(e!==n);return i}function ud(n,t){let e=uh(n.i,n.x,n.y),i=uh(t.i,t.x,t.y),s=n.next,r=t.prev;return n.next=t,t.prev=n,e.next=s,s.prev=e,i.next=e,e.prev=i,r.next=i,i.prev=r,i}function uf(n,t,e,i){let s=uh(n,t,e);return i?(s.next=i.next,s.prev=i,i.next.prev=s,i.next=s):(s.prev=s,s.next=s),s}function ro(n){n.next.prev=n.prev,n.prev.next=n.next,n.prevZ&&(n.prevZ.nextZ=n.nextZ),n.nextZ&&(n.nextZ.prevZ=n.prevZ)}function uh(n,t,e){return{i:n,x:t,y:e,prev:null,next:null,z:0,prevZ:null,nextZ:null,steiner:!1}}function Hm(n,t,e,i){let s=0;for(let r=t,o=e-i;r<e;r+=i)s+=(n[o]-n[r])*(n[r+1]+n[o+1]),o=r;return s}var fh=class{static triangulate(t,e,i=2){return Tm(t,e,i)}},ai=class n{static area(t){let e=t.length,i=0;for(let s=e-1,r=0;r<e;s=r++)i+=t[s].x*t[r].y-t[r].x*t[s].y;return i*.5}static isClockWise(t){return n.area(t)<0}static triangulateShape(t,e){let i=[],s=[],r=[];ff(t),df(i,t);let o=t.length;e.forEach(ff);for(let l=0;l<e.length;l++)s.push(o),o+=e[l].length,df(i,e[l]);let a=fh.triangulate(i,s);for(let l=0;l<a.length;l+=3)r.push(a.slice(l,l+3));return r}};function ff(n){let t=n.length;t>2&&n[t-1].equals(n[0])&&n.pop()}function df(n,t){for(let e=0;e<t.length;e++)n.push(t[e].x),n.push(t[e].y)}var oo=class n extends an{constructor(t=new Ji([new xt(.5,.5),new xt(-.5,.5),new xt(-.5,-.5),new xt(.5,-.5)]),e={}){super(),this.type="ExtrudeGeometry",this.parameters={shapes:t,options:e},t=Array.isArray(t)?t:[t];let i=this,s=[],r=[];for(let a=0,l=t.length;a<l;a++){let c=t[a];o(c)}this.setAttribute("position",new Te(s,3)),this.setAttribute("uv",new Te(r,2)),this.computeVertexNormals();function o(a){let l=[],c=e.curveSegments!==void 0?e.curveSegments:12,h=e.steps!==void 0?e.steps:1,f=e.depth!==void 0?e.depth:1,u=e.bevelEnabled!==void 0?e.bevelEnabled:!0,d=e.bevelThickness!==void 0?e.bevelThickness:.2,_=e.bevelSize!==void 0?e.bevelSize:d-.1,S=e.bevelOffset!==void 0?e.bevelOffset:0,m=e.bevelSegments!==void 0?e.bevelSegments:3,g=e.extrudePath,x=e.UVGenerator!==void 0?e.UVGenerator:Gm,w,M=!1,C,T,p,v;if(g){w=g.getSpacedPoints(h),M=!0,u=!1;let lt=g.isCatmullRomCurve3?g.closed:!1;C=g.computeFrenetFrames(h,lt),T=new W,p=new W,v=new W}u||(m=0,d=0,_=0,S=0);let A=a.extractPoints(c),E=A.shape,R=A.holes;if(!ai.isClockWise(E)){E=E.reverse();for(let lt=0,ht=R.length;lt<ht;lt++){let ft=R[lt];ai.isClockWise(ft)&&(R[lt]=ft.reverse())}}function H(lt){let ft=10000000000000001e-36,Pt=lt[0];for(let yt=1;yt<=lt.length;yt++){let ee=yt%lt.length,Bt=lt[ee],fe=Bt.x-Pt.x,Zt=Bt.y-Pt.y,ye=fe*fe+Zt*Zt,z=Math.max(Math.abs(Bt.x),Math.abs(Bt.y),Math.abs(Pt.x),Math.abs(Pt.y)),se=ft*z*z;if(ye<=se){lt.splice(ee,1),yt--;continue}Pt=Bt}}H(E),R.forEach(H);let N=R.length,D=E;for(let lt=0;lt<N;lt++){let ht=R[lt];E=E.concat(ht)}function U(lt,ht,ft){return ht||ne("ExtrudeGeometry: vec does not exist"),lt.clone().addScaledVector(ht,ft)}let I=E.length;function k(lt,ht,ft){let Pt,yt,ee,Bt=lt.x-ht.x,fe=lt.y-ht.y,Zt=ft.x-lt.x,ye=ft.y-lt.y,z=Bt*Bt+fe*fe,se=Bt*ye-fe*Zt;if(Math.abs(se)>Number.EPSILON){let de=Math.sqrt(z),we=Math.sqrt(Zt*Zt+ye*ye),At=ht.x-fe/de,Ne=ht.y+Bt/de,Wt=ft.x-ye/we,Jt=ft.y+Zt/we,L=((Wt-At)*ye-(Jt-Ne)*Zt)/(Bt*ye-fe*Zt);Pt=At+Bt*L-lt.x,yt=Ne+fe*L-lt.y;let y=Pt*Pt+yt*yt;if(y<=2)return new xt(Pt,yt);ee=Math.sqrt(y/2)}else{let de=!1;Bt>Number.EPSILON?Zt>Number.EPSILON&&(de=!0):Bt<-Number.EPSILON?Zt<-Number.EPSILON&&(de=!0):Math.sign(fe)===Math.sign(ye)&&(de=!0),de?(Pt=-fe,yt=Bt,ee=Math.sqrt(z)):(Pt=Bt,yt=fe,ee=Math.sqrt(z/2))}return new xt(Pt/ee,yt/ee)}let V=[];for(let lt=0,ht=D.length,ft=ht-1,Pt=lt+1;lt<ht;lt++,ft++,Pt++)ft===ht&&(ft=0),Pt===ht&&(Pt=0),V[lt]=k(D[lt],D[ft],D[Pt]);let K=[],at,_t=V.concat();for(let lt=0,ht=N;lt<ht;lt++){let ft=R[lt];at=[];for(let Pt=0,yt=ft.length,ee=yt-1,Bt=Pt+1;Pt<yt;Pt++,ee++,Bt++)ee===yt&&(ee=0),Bt===yt&&(Bt=0),at[Pt]=k(ft[Pt],ft[ee],ft[Bt]);K.push(at),_t=_t.concat(at)}let Nt;if(m===0)Nt=ai.triangulateShape(D,R);else{let lt=[],ht=[];for(let ft=0;ft<m;ft++){let Pt=ft/m,yt=d*Math.cos(Pt*Math.PI/2),ee=_*Math.sin(Pt*Math.PI/2)+S;for(let Bt=0,fe=D.length;Bt<fe;Bt++){let Zt=U(D[Bt],V[Bt],ee);Ot(Zt.x,Zt.y,-yt),Pt===0&&lt.push(Zt)}for(let Bt=0,fe=N;Bt<fe;Bt++){let Zt=R[Bt];at=K[Bt];let ye=[];for(let z=0,se=Zt.length;z<se;z++){let de=U(Zt[z],at[z],ee);Ot(de.x,de.y,-yt),Pt===0&&ye.push(de)}Pt===0&&ht.push(ye)}}Nt=ai.triangulateShape(lt,ht)}let j=Nt.length,wt=_+S;for(let lt=0;lt<I;lt++){let ht=u?U(E[lt],_t[lt],wt):E[lt];M?(p.copy(C.normals[0]).multiplyScalar(ht.x),T.copy(C.binormals[0]).multiplyScalar(ht.y),v.copy(w[0]).add(p).add(T),Ot(v.x,v.y,v.z)):Ot(ht.x,ht.y,0)}for(let lt=1;lt<=h;lt++)for(let ht=0;ht<I;ht++){let ft=u?U(E[ht],_t[ht],wt):E[ht];M?(p.copy(C.normals[lt]).multiplyScalar(ft.x),T.copy(C.binormals[lt]).multiplyScalar(ft.y),v.copy(w[lt]).add(p).add(T),Ot(v.x,v.y,v.z)):Ot(ft.x,ft.y,f/h*lt)}for(let lt=m-1;lt>=0;lt--){let ht=lt/m,ft=d*Math.cos(ht*Math.PI/2),Pt=_*Math.sin(ht*Math.PI/2)+S;for(let yt=0,ee=D.length;yt<ee;yt++){let Bt=U(D[yt],V[yt],Pt);Ot(Bt.x,Bt.y,f+ft)}for(let yt=0,ee=R.length;yt<ee;yt++){let Bt=R[yt];at=K[yt];for(let fe=0,Zt=Bt.length;fe<Zt;fe++){let ye=U(Bt[fe],at[fe],Pt);M?Ot(ye.x,ye.y+w[h-1].y,w[h-1].x+ft):Ot(ye.x,ye.y,f+ft)}}}It(),Vt();function It(){let lt=s.length/3;if(u){let ht=0,ft=I*ht;for(let Pt=0;Pt<j;Pt++){let yt=Nt[Pt];xe(yt[2]+ft,yt[1]+ft,yt[0]+ft)}ht=h+m*2,ft=I*ht;for(let Pt=0;Pt<j;Pt++){let yt=Nt[Pt];xe(yt[0]+ft,yt[1]+ft,yt[2]+ft)}}else{for(let ht=0;ht<j;ht++){let ft=Nt[ht];xe(ft[2],ft[1],ft[0])}for(let ht=0;ht<j;ht++){let ft=Nt[ht];xe(ft[0]+I*h,ft[1]+I*h,ft[2]+I*h)}}i.addGroup(lt,s.length/3-lt,0)}function Vt(){let lt=s.length/3,ht=0;Et(D,ht),ht+=D.length;for(let ft=0,Pt=R.length;ft<Pt;ft++){let yt=R[ft];Et(yt,ht),ht+=yt.length}i.addGroup(lt,s.length/3-lt,1)}function Et(lt,ht){let ft=lt.length;for(;--ft>=0;){let Pt=ft,yt=ft-1;yt<0&&(yt=lt.length-1);for(let ee=0,Bt=h+m*2;ee<Bt;ee++){let fe=I*ee,Zt=I*(ee+1),ye=ht+Pt+fe,z=ht+yt+fe,se=ht+yt+Zt,de=ht+Pt+Zt;$t(ye,z,se,de)}}}function Ot(lt,ht,ft){l.push(lt),l.push(ht),l.push(ft)}function xe(lt,ht,ft){te(lt),te(ht),te(ft);let Pt=s.length/3,yt=x.generateTopUV(i,s,Pt-3,Pt-2,Pt-1);ue(yt[0]),ue(yt[1]),ue(yt[2])}function $t(lt,ht,ft,Pt){te(lt),te(ht),te(Pt),te(ht),te(ft),te(Pt);let yt=s.length/3,ee=x.generateSideWallUV(i,s,yt-6,yt-3,yt-2,yt-1);ue(ee[0]),ue(ee[1]),ue(ee[3]),ue(ee[1]),ue(ee[2]),ue(ee[3])}function te(lt){s.push(l[lt*3+0]),s.push(l[lt*3+1]),s.push(l[lt*3+2])}function ue(lt){r.push(lt.x),r.push(lt.y)}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes,i=this.parameters.options;return Vm(e,i,t)}static fromJSON(t,e){let i=[];for(let r=0,o=t.shapes.length;r<o;r++){let a=e[t.shapes[r]];i.push(a)}let s=t.options.extrudePath;return s!==void 0&&(t.options.extrudePath=new ch[s.type]().fromJSON(s)),new n(i,t.options)}},Gm={generateTopUV:function(n,t,e,i,s){let r=t[e*3],o=t[e*3+1],a=t[i*3],l=t[i*3+1],c=t[s*3],h=t[s*3+1];return[new xt(r,o),new xt(a,l),new xt(c,h)]},generateSideWallUV:function(n,t,e,i,s,r){let o=t[e*3],a=t[e*3+1],l=t[e*3+2],c=t[i*3],h=t[i*3+1],f=t[i*3+2],u=t[s*3],d=t[s*3+1],_=t[s*3+2],S=t[r*3],m=t[r*3+1],g=t[r*3+2];return Math.abs(a-h)<Math.abs(o-c)?[new xt(o,1-l),new xt(c,1-f),new xt(u,1-_),new xt(S,1-g)]:[new xt(a,1-l),new xt(h,1-f),new xt(d,1-_),new xt(m,1-g)]}};function Vm(n,t,e){if(e.shapes=[],Array.isArray(n))for(let i=0,s=n.length;i<s;i++){let r=n[i];e.shapes.push(r.uuid)}else e.shapes.push(n.uuid);return e.options=Object.assign({},t),t.extrudePath!==void 0&&(e.options.extrudePath=t.extrudePath.toJSON()),e}var ao=class n extends an{constructor(t=[new xt(0,-.5),new xt(.5,0),new xt(0,.5)],e=12,i=0,s=Math.PI*2){super(),this.type="LatheGeometry",this.parameters={points:t,segments:e,phiStart:i,phiLength:s},e=Math.floor(e),s=_e(s,0,Math.PI*2);let r=[],o=[],a=[],l=[],c=[],h=1/e,f=new W,u=new xt,d=new W,_=new W,S=new W,m=0,g=0;for(let x=0;x<=t.length-1;x++)switch(x){case 0:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,d.x=g*1,d.y=-m,d.z=g*0,S.copy(d),d.normalize(),l.push(d.x,d.y,d.z);break;case t.length-1:S.normalize(),l.push(S.x,S.y,S.z);break;default:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,d.x=g*1,d.y=-m,d.z=g*0,_.copy(d),d.x+=S.x,d.y+=S.y,d.z+=S.z,d.normalize(),l.push(d.x,d.y,d.z),S.copy(_)}for(let x=0;x<=e;x++){let w=i+x*h*s,M=Math.sin(w),C=Math.cos(w);for(let T=0;T<=t.length-1;T++){f.x=t[T].x*M,f.y=t[T].y,f.z=t[T].x*C,o.push(f.x,f.y,f.z),u.x=x/e,u.y=T/(t.length-1),a.push(u.x,u.y);let p=l[3*T+0]*M,v=l[3*T+1],A=l[3*T+0]*C;c.push(p,v,A)}}for(let x=0;x<e;x++)for(let w=0;w<t.length-1;w++){let M=w+x*t.length,C=M,T=M+t.length,p=M+t.length+1,v=M+1;r.push(C,T,v),r.push(p,v,T)}this.setIndex(r),this.setAttribute("position",new Te(o,3)),this.setAttribute("uv",new Te(a,2)),this.setAttribute("normal",new Te(c,3))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.points,t.segments,t.phiStart,t.phiLength)}};var Ki=class n extends an{constructor(t=1,e=1,i=1,s=1){super(),this.type="PlaneGeometry",this.parameters={width:t,height:e,widthSegments:i,heightSegments:s};let r=t/2,o=e/2,a=Math.floor(i),l=Math.floor(s),c=a+1,h=l+1,f=t/a,u=e/l,d=[],_=[],S=[],m=[];for(let g=0;g<h;g++){let x=g*u-o;for(let w=0;w<c;w++){let M=w*f-r;_.push(M,-x,0),S.push(0,0,1),m.push(w/a),m.push(1-g/l)}}for(let g=0;g<l;g++)for(let x=0;x<a;x++){let w=x+c*g,M=x+c*(g+1),C=x+1+c*(g+1),T=x+1+c*g;d.push(w,M,T),d.push(M,C,T)}this.setIndex(d),this.setAttribute("position",new Te(_,3)),this.setAttribute("normal",new Te(S,3)),this.setAttribute("uv",new Te(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.widthSegments,t.heightSegments)}},Ci=class n extends an{constructor(t=.5,e=1,i=32,s=1,r=0,o=Math.PI*2){super(),this.type="RingGeometry",this.parameters={innerRadius:t,outerRadius:e,thetaSegments:i,phiSegments:s,thetaStart:r,thetaLength:o},i=Math.max(3,i),s=Math.max(1,s);let a=[],l=[],c=[],h=[],f=t,u=(e-t)/s,d=new W,_=new xt;for(let S=0;S<=s;S++){for(let m=0;m<=i;m++){let g=r+m/i*o;d.x=f*Math.cos(g),d.y=f*Math.sin(g),l.push(d.x,d.y,d.z),c.push(0,0,1),_.x=(d.x/e+1)/2,_.y=(d.y/e+1)/2,h.push(_.x,_.y)}f+=u}for(let S=0;S<s;S++){let m=S*(i+1);for(let g=0;g<i;g++){let x=g+m,w=x,M=x+i+1,C=x+i+2,T=x+1;a.push(w,M,T),a.push(M,C,T)}}this.setIndex(a),this.setAttribute("position",new Te(l,3)),this.setAttribute("normal",new Te(c,3)),this.setAttribute("uv",new Te(h,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.innerRadius,t.outerRadius,t.thetaSegments,t.phiSegments,t.thetaStart,t.thetaLength)}},lo=class n extends an{constructor(t=new Ji([new xt(0,.5),new xt(-.5,-.5),new xt(.5,-.5)]),e=12){super(),this.type="ShapeGeometry",this.parameters={shapes:t,curveSegments:e};let i=[],s=[],r=[],o=[],a=0,l=0;if(Array.isArray(t)===!1)c(t);else for(let h=0;h<t.length;h++)c(t[h]),this.addGroup(a,l,h),a+=l,l=0;this.setIndex(i),this.setAttribute("position",new Te(s,3)),this.setAttribute("normal",new Te(r,3)),this.setAttribute("uv",new Te(o,2));function c(h){let f=s.length/3,u=h.extractPoints(e),d=u.shape,_=u.holes;ai.isClockWise(d)===!1&&(d=d.reverse());for(let m=0,g=_.length;m<g;m++){let x=_[m];ai.isClockWise(x)===!0&&(_[m]=x.reverse())}let S=ai.triangulateShape(d,_);for(let m=0,g=_.length;m<g;m++){let x=_[m];d=d.concat(x)}for(let m=0,g=d.length;m<g;m++){let x=d[m];s.push(x.x,x.y,0),r.push(0,0,1),o.push(x.x,x.y)}for(let m=0,g=S.length;m<g;m++){let x=S[m],w=x[0]+f,M=x[1]+f,C=x[2]+f;i.push(w,M,C),l+=3}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes;return Wm(e,t)}static fromJSON(t,e){let i=[];for(let s=0,r=t.shapes.length;s<r;s++){let o=e[t.shapes[s]];i.push(o)}return new n(i,t.curveSegments)}};function Wm(n,t){if(t.shapes=[],Array.isArray(n))for(let e=0,i=n.length;e<i;e++){let s=n[e];t.shapes.push(s.uuid)}else t.shapes.push(n.uuid);return t}var co=class n extends an{constructor(t=1,e=32,i=16,s=0,r=Math.PI*2,o=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:t,widthSegments:e,heightSegments:i,phiStart:s,phiLength:r,thetaStart:o,thetaLength:a},e=Math.max(3,Math.floor(e)),i=Math.max(2,Math.floor(i));let l=Math.min(o+a,Math.PI),c=0,h=[],f=new W,u=new W,d=[],_=[],S=[],m=[];for(let g=0;g<=i;g++){let x=[],w=g/i,M=o+w*a,C=t*Math.cos(M),T=Math.sqrt(t*t-C*C),p=0;g===0&&o===0?p=.5/e:g===i&&l===Math.PI&&(p=-.5/e);for(let v=0;v<=e;v++){let A=v/e,E=s+A*r;f.x=-T*Math.cos(E),f.y=C,f.z=T*Math.sin(E),_.push(f.x,f.y,f.z),u.copy(f).normalize(),S.push(u.x,u.y,u.z),m.push(A+p,1-w),x.push(c++)}h.push(x)}for(let g=0;g<i;g++)for(let x=0;x<e;x++){let w=h[g][x+1],M=h[g][x],C=h[g+1][x],T=h[g+1][x+1];(g!==0||o>0)&&d.push(w,M,T),(g!==i-1||l<Math.PI)&&d.push(M,C,T)}this.setIndex(d),this.setAttribute("position",new Te(_,3)),this.setAttribute("normal",new Te(S,3)),this.setAttribute("uv",new Te(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.widthSegments,t.heightSegments,t.phiStart,t.phiLength,t.thetaStart,t.thetaLength)}};function As(n){let t={};for(let e in n){t[e]={};for(let i in n[e]){let s=n[e][i];if(pf(s))s.isRenderTargetTexture?(jt("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),t[e][i]=null):t[e][i]=s.clone();else if(Array.isArray(s))if(pf(s[0])){let r=[];for(let o=0,a=s.length;o<a;o++)r[o]=s[o].clone();t[e][i]=r}else t[e][i]=s.slice();else t[e][i]=s}}return t}function gn(n){let t={};for(let e=0;e<n.length;e++){let i=As(n[e]);for(let s in i)t[s]=i[s]}return t}function pf(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function Xm(n){let t=[];for(let e=0;e<n.length;e++)t.push(n[e].clone());return t}function Wh(n){let t=n.getRenderTarget();return t===null?n.outputColorSpace:t.isXRRenderTarget===!0?t.texture.colorSpace:be.workingColorSpace}var fd={clone:As,merge:gn},qm=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,Ym=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,hi=class extends Ai{constructor(t){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=qm,this.fragmentShader=Ym,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,t!==void 0&&this.setValues(t)}copy(t){return super.copy(t),this.fragmentShader=t.fragmentShader,this.vertexShader=t.vertexShader,this.uniforms=As(t.uniforms),this.uniformsGroups=Xm(t.uniformsGroups),this.defines=Object.assign({},t.defines),this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.fog=t.fog,this.lights=t.lights,this.clipping=t.clipping,this.extensions=Object.assign({},t.extensions),this.glslVersion=t.glslVersion,this.defaultAttributeValues=Object.assign({},t.defaultAttributeValues),this.index0AttributeName=t.index0AttributeName,this.uniformsNeedUpdate=t.uniformsNeedUpdate,this}toJSON(t){let e=super.toJSON(t);e.glslVersion=this.glslVersion,e.uniforms={};for(let s in this.uniforms){let o=this.uniforms[s].value;o&&o.isTexture?e.uniforms[s]={type:"t",value:o.toJSON(t).uuid}:o&&o.isColor?e.uniforms[s]={type:"c",value:o.getHex()}:o&&o.isVector2?e.uniforms[s]={type:"v2",value:o.toArray()}:o&&o.isVector3?e.uniforms[s]={type:"v3",value:o.toArray()}:o&&o.isVector4?e.uniforms[s]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?e.uniforms[s]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?e.uniforms[s]={type:"m4",value:o.toArray()}:e.uniforms[s]={value:o}}Object.keys(this.defines).length>0&&(e.defines=this.defines),e.vertexShader=this.vertexShader,e.fragmentShader=this.fragmentShader,e.lights=this.lights,e.clipping=this.clipping;let i={};for(let s in this.extensions)this.extensions[s]===!0&&(i[s]=!0);return Object.keys(i).length>0&&(e.extensions=i),e}fromJSON(t,e){if(super.fromJSON(t,e),t.uniforms!==void 0)for(let i in t.uniforms){let s=t.uniforms[i];switch(this.uniforms[i]={},s.type){case"t":this.uniforms[i].value=e[s.value]||null;break;case"c":this.uniforms[i].value=new ce().setHex(s.value);break;case"v2":this.uniforms[i].value=new xt().fromArray(s.value);break;case"v3":this.uniforms[i].value=new W().fromArray(s.value);break;case"v4":this.uniforms[i].value=new He().fromArray(s.value);break;case"m3":this.uniforms[i].value=new oe().fromArray(s.value);break;case"m4":this.uniforms[i].value=new De().fromArray(s.value);break;default:this.uniforms[i].value=s.value}}if(t.defines!==void 0&&(this.defines=t.defines),t.vertexShader!==void 0&&(this.vertexShader=t.vertexShader),t.fragmentShader!==void 0&&(this.fragmentShader=t.fragmentShader),t.glslVersion!==void 0&&(this.glslVersion=t.glslVersion),t.extensions!==void 0)for(let i in t.extensions)this.extensions[i]=t.extensions[i];return t.lights!==void 0&&(this.lights=t.lights),t.clipping!==void 0&&(this.clipping=t.clipping),this}},Xa=class extends hi{constructor(t){super(t),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},ui=class extends Ai{constructor(t){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new ce(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new ce(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Po,this.normalScale=new xt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.defines={STANDARD:""},this.color.copy(t.color),this.roughness=t.roughness,this.metalness=t.metalness,this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.roughnessMap=t.roughnessMap,this.metalnessMap=t.metalnessMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.envMapIntensity=t.envMapIntensity,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},ho=class extends ui{constructor(t){super(),this.isMeshPhysicalMaterial=!0,this.defines={STANDARD:"",PHYSICAL:""},this.type="MeshPhysicalMaterial",this.anisotropyRotation=0,this.anisotropyMap=null,this.clearcoatMap=null,this.clearcoatRoughness=0,this.clearcoatRoughnessMap=null,this.clearcoatNormalScale=new xt(1,1),this.clearcoatNormalMap=null,this.diffuseRoughnessMap=null,this.ior=1.5,Object.defineProperty(this,"reflectivity",{get:function(){return _e(2.5*(this.ior-1)/(this.ior+1),0,1)},set:function(e){this.ior=(1+.4*e)/(1-.4*e)}}),this.iridescenceMap=null,this.iridescenceIOR=1.3,this.iridescenceThicknessMinimum=100,this.iridescenceThicknessMaximum=400,this.iridescenceThicknessMap=null,this.sheenColor=new ce(0),this.sheenColorMap=null,this.sheenRoughness=1,this.sheenRoughnessMap=null,this.transmissionMap=null,this.thickness=0,this.thicknessMap=null,this.attenuationDistance=1/0,this.attenuationColor=new ce(1,1,1),this.specularIntensity=1,this.specularIntensityMap=null,this.specularColor=new ce(1,1,1),this.specularColorMap=null,this._anisotropy=0,this._clearcoat=0,this._diffuseRoughness=0,this._dispersion=0,this._iridescence=0,this._retroreflectivity=0,this._sheen=0,this._transmission=0,this.setValues(t)}get anisotropy(){return this._anisotropy}set anisotropy(t){this._anisotropy>0!=t>0&&this.version++,this._anisotropy=t}get clearcoat(){return this._clearcoat}set clearcoat(t){this._clearcoat>0!=t>0&&this.version++,this._clearcoat=t}get diffuseRoughness(){return this._diffuseRoughness}set diffuseRoughness(t){this._diffuseRoughness>0!=t>0&&this.version++,this._diffuseRoughness=t}get iridescence(){return this._iridescence}set iridescence(t){this._iridescence>0!=t>0&&this.version++,this._iridescence=t}get dispersion(){return this._dispersion}set dispersion(t){this._dispersion>0!=t>0&&this.version++,this._dispersion=t}get retroreflectivity(){return this._retroreflectivity}set retroreflectivity(t){this._retroreflectivity>0!=t>0&&this.version++,this._retroreflectivity=t}get sheen(){return this._sheen}set sheen(t){this._sheen>0!=t>0&&this.version++,this._sheen=t}get transmission(){return this._transmission}set transmission(t){this._transmission>0!=t>0&&this.version++,this._transmission=t}get iridescenceThicknessRange(){return xs('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),[this.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum]}set iridescenceThicknessRange(t){xs('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),this.iridescenceThicknessMinimum=t[0],this.iridescenceThicknessMaximum=t[1]}copy(t){return super.copy(t),this.defines={STANDARD:"",PHYSICAL:""},this.anisotropy=t.anisotropy,this.anisotropyRotation=t.anisotropyRotation,this.anisotropyMap=t.anisotropyMap,this.clearcoat=t.clearcoat,this.clearcoatMap=t.clearcoatMap,this.clearcoatRoughness=t.clearcoatRoughness,this.clearcoatRoughnessMap=t.clearcoatRoughnessMap,this.clearcoatNormalMap=t.clearcoatNormalMap,this.clearcoatNormalScale.copy(t.clearcoatNormalScale),this.diffuseRoughness=t.diffuseRoughness,this.diffuseRoughnessMap=t.diffuseRoughnessMap,this.dispersion=t.dispersion,this.ior=t.ior,this.iridescence=t.iridescence,this.iridescenceMap=t.iridescenceMap,this.iridescenceIOR=t.iridescenceIOR,this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum,this.iridescenceThicknessMap=t.iridescenceThicknessMap,this.retroreflectivity=t.retroreflectivity,this.sheen=t.sheen,this.sheenColor.copy(t.sheenColor),this.sheenColorMap=t.sheenColorMap,this.sheenRoughness=t.sheenRoughness,this.sheenRoughnessMap=t.sheenRoughnessMap,this.transmission=t.transmission,this.transmissionMap=t.transmissionMap,this.thickness=t.thickness,this.thicknessMap=t.thicknessMap,this.attenuationDistance=t.attenuationDistance,this.attenuationColor.copy(t.attenuationColor),this.specularIntensity=t.specularIntensity,this.specularIntensityMap=t.specularIntensityMap,this.specularColor.copy(t.specularColor),this.specularColorMap=t.specularColorMap,this}};var uo=class extends Ai{constructor(t){super(),this.isMeshLambertMaterial=!0,this.type="MeshLambertMaterial",this.color=new ce(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new ce(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Po,this.normalScale=new xt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.combine=ol,this.reflectivity=1,this.envMapIntensity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.envMapIntensity=t.envMapIntensity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},qa=class extends Ai{constructor(t){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=Yf,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(t)}copy(t){return super.copy(t),this.depthPacking=t.depthPacking,this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this}},Ya=class extends Ai{constructor(t){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(t)}copy(t){return super.copy(t),this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this}};function Zs(n,t){return!n||n.constructor===t?n:typeof t.BYTES_PER_ELEMENT=="number"?new t(n):Array.prototype.slice.call(n)}function va(n){return n!==void 0&&n.inTangents!==void 0&&n.outTangents!==void 0}var Qi=class{constructor(t,e,i,s){this.parameterPositions=t,this._cachedIndex=0,this.resultBuffer=s!==void 0?s:new e.constructor(i),this.sampleValues=e,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(t){let e=this.parameterPositions,i=this._cachedIndex,s=e[i],r=e[i-1];n:{t:{let o;e:{i:if(!(t<s)){for(let a=i+2;;){if(s===void 0){if(t<r)break i;return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(r=s,s=e[++i],t<s)break t}o=e.length;break e}if(!(t>=r)){let a=e[1];t<a&&(i=2,r=a);for(let l=i-2;;){if(r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===l)break;if(s=r,r=e[--i-1],t>=r)break t}o=i,i=0;break e}break n}for(;i<o;){let a=i+o>>>1;t<e[a]?o=a:i=a+1}if(s=e[i],r=e[i-1],r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(s===void 0)return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,r,s)}return this.interpolate_(i,r,t,s)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(t){let e=this.resultBuffer,i=this.sampleValues,s=this.valueSize,r=t*s;for(let o=0;o!==s;++o)e[o]=i[r+o];return e}interpolate_(){throw new Error("THREE.Interpolant: Call to abstract method.")}intervalChanged_(){}},$a=class extends Qi{constructor(t,e,i,s){super(t,e,i,s),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:oh,endingEnd:oh}}intervalChanged_(t,e,i){let s=this.parameterPositions,r=t-2,o=t+1,a=s[r],l=s[o];if(a===void 0)switch(this.getSettings_().endingStart){case ah:r=t,a=2*e-i;break;case lh:r=s.length-2,a=e+s[r]-s[r+1];break;default:r=t,a=i}if(l===void 0)switch(this.getSettings_().endingEnd){case ah:o=t,l=2*i-e;break;case lh:o=1,l=i+s[1]-s[0];break;default:o=t-1,l=e}let c=(i-e)*.5,h=this.valueSize;this._weightPrev=c/(e-a),this._weightNext=c/(l-i),this._offsetPrev=r*h,this._offsetNext=o*h}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this._offsetPrev,f=this._offsetNext,u=this._weightPrev,d=this._weightNext,_=(i-e)/(s-e),S=_*_,m=S*_,g=-u*m+2*u*S-u*_,x=(1+u)*m+(-1.5-2*u)*S+(-.5+u)*_+1,w=(-1-d)*m+(1.5+d)*S+.5*_,M=d*m-d*S;for(let C=0;C!==a;++C)r[C]=g*o[h+C]+x*o[c+C]+w*o[l+C]+M*o[f+C];return r}},Za=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=(i-e)/(s-e),f=1-h;for(let u=0;u!==a;++u)r[u]=o[c+u]*f+o[l+u]*h;return r}},Ja=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t){return this.copySampleValue_(t-1)}},Ka=class extends Qi{interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this.inTangents,f=this.outTangents;if(!h||!f){let _=(i-e)/(s-e),S=1-_;for(let m=0;m!==a;++m)r[m]=o[c+m]*S+o[l+m]*_;return r}let u=a*2,d=t-1;for(let _=0;_!==a;++_){let S=o[c+_],m=o[l+_],g=d*u+_*2,x=f[g],w=f[g+1],M=t*u+_*2,C=h[M],T=h[M+1],p=Zm(i,e,x,C,s);r[_]=dd(p,S,w,T,m)}return r}};function dd(n,t,e,i,s){let r=1-n;return r*r*r*t+3*r*r*n*e+3*r*n*n*i+n*n*n*s}function $m(n,t,e,i,s){let r=1-n;return 3*r*r*(e-t)+6*r*n*(i-e)+3*n*n*(s-i)}function Zm(n,t,e,i,s){let r=(n-t)/(s-t);for(let o=0;o<8;o++){let a=dd(r,t,e,i,s)-n;if(Math.abs(a)<1e-10)break;let l=$m(r,t,e,i,s);if(Math.abs(l)<1e-10)break;r=Math.max(0,Math.min(1,r-a/l))}return r}var Pn=class{constructor(t,e,i,s){if(t===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(e===void 0||e.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+t);this.name=t,this.times=Zs(e,this.TimeBufferType),this.values=Zs(i,this.ValueBufferType),this.setInterpolation(s||this.DefaultInterpolation)}static toJSON(t){let e=t.constructor,i;if(e.toJSON!==this.toJSON)i=e.toJSON(t);else{i={name:t.name,times:Zs(t.times,Array),values:Zs(t.values,Array)};let s=t.getInterpolation();s!==t.DefaultInterpolation&&(i.interpolation=s),va(t.settings)&&(i.settings={inTangents:Zs(t.settings.inTangents,Array),outTangents:Zs(t.settings.outTangents,Array)})}return i.type=t.ValueTypeName,i}InterpolantFactoryMethodDiscrete(t){return new Ja(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodLinear(t){return new Za(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodSmooth(t){return new $a(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodBezier(t){let e=new Ka(this.times,this.values,this.getValueSize(),t);return this.settings&&(e.inTangents=this.settings.inTangents,e.outTangents=this.settings.outTangents),e}setInterpolation(t){let e;switch(t){case kr:e=this.InterpolantFactoryMethodDiscrete;break;case Da:e=this.InterpolantFactoryMethodLinear;break;case ba:e=this.InterpolantFactoryMethodSmooth;break;case rh:e=this.InterpolantFactoryMethodBezier;break}if(e===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(t!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return jt("KeyframeTrack:",i),this}return this.createInterpolant=e,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return kr;case this.InterpolantFactoryMethodLinear:return Da;case this.InterpolantFactoryMethodSmooth:return ba;case this.InterpolantFactoryMethodBezier:return rh}}getValueSize(){return this.values.length/this.times.length}shift(t){if(t!==0){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]+=t;va(this.settings)&&(mf(this.settings.inTangents,t),mf(this.settings.outTangents,t))}return this}scale(t){if(t!==1){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]*=t;va(this.settings)&&(gf(this.settings.inTangents,t),gf(this.settings.outTangents,t))}return this}trim(t,e){let i=this.times,s=i.length,r=0,o=s-1;for(;r!==s&&i[r]<t;)++r;for(;o!==-1&&i[o]>e;)--o;if(++o,r!==0||o!==s){r>=o&&(o=Math.max(o,1),r=o-1);let a=this.getValueSize();this.times=i.slice(r,o),this.values=this.values.slice(r*a,o*a)}return this}validate(){let t=!0,e=this.getValueSize();e-Math.floor(e)!==0&&(ne("KeyframeTrack: Invalid value size in track.",this),t=!1);let i=this.times,s=this.values,r=i.length;r===0&&(ne("KeyframeTrack: Track is empty.",this),t=!1);let o=null;for(let a=0;a!==r;a++){let l=i[a];if(typeof l=="number"&&isNaN(l)){ne("KeyframeTrack: Time is not a valid number.",this,a,l),t=!1;break}if(o!==null&&o>l){ne("KeyframeTrack: Out of order keys.",this,a,l,o),t=!1;break}o=l}if(s!==void 0&&Zp(s))for(let a=0,l=s.length;a!==l;++a){let c=s[a];if(isNaN(c)){ne("KeyframeTrack: Value is not a valid number.",this,a,c),t=!1;break}}return t}optimize(){let t=this.times.slice(),e=this.values.slice(),i=this.getValueSize(),s=this.getInterpolation()===ba,r=t.length-1,o=1;for(let a=1;a<r;++a){let l=!1,c=t[a],h=t[a+1];if(c!==h&&(a!==1||c!==t[0]))if(s)l=!0;else{let f=a*i,u=f-i,d=f+i;for(let _=0;_!==i;++_){let S=e[f+_];if(S!==e[u+_]||S!==e[d+_]){l=!0;break}}}if(l){if(a!==o){t[o]=t[a];let f=a*i,u=o*i;for(let d=0;d!==i;++d)e[u+d]=e[f+d]}++o}}if(r>0){t[o]=t[r];for(let a=r*i,l=o*i,c=0;c!==i;++c)e[l+c]=e[a+c];++o}return o!==t.length?(this.times=t.slice(0,o),this.values=e.slice(0,o*i)):(this.times=t,this.values=e),this}clone(){let t=this.times.slice(),e=this.values.slice(),i=this.constructor,s=new i(this.name,t,e);return s.createInterpolant=this.createInterpolant,va(this.settings)&&(s.settings={inTangents:this.settings.inTangents.slice(),outTangents:this.settings.outTangents.slice()}),s}};function mf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]+=t}function gf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]*=t}Pn.prototype.ValueTypeName="";Pn.prototype.TimeBufferType=Float32Array;Pn.prototype.ValueBufferType=Float32Array;Pn.prototype.DefaultInterpolation=Da;var ji=class extends Pn{constructor(t,e,i){super(t,e,i)}};ji.prototype.ValueTypeName="bool";ji.prototype.ValueBufferType=Array;ji.prototype.DefaultInterpolation=kr;ji.prototype.InterpolantFactoryMethodLinear=void 0;ji.prototype.InterpolantFactoryMethodSmooth=void 0;var Qa=class extends Pn{constructor(t,e,i,s){super(t,e,i,s)}};Qa.prototype.ValueTypeName="color";var ja=class extends Pn{constructor(t,e,i,s){super(t,e,i,s)}};ja.prototype.ValueTypeName="number";var tl=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=(i-e)/(s-e),c=t*a;for(let h=c+a;c!==h;c+=4)bn.slerpFlat(r,0,o,c-a,o,c,l);return r}},fo=class extends Pn{constructor(t,e,i,s){super(t,e,i,s)}InterpolantFactoryMethodLinear(t){return new tl(this.times,this.values,this.getValueSize(),t)}};fo.prototype.ValueTypeName="quaternion";fo.prototype.InterpolantFactoryMethodSmooth=void 0;var ts=class extends Pn{constructor(t,e,i){super(t,e,i)}};ts.prototype.ValueTypeName="string";ts.prototype.ValueBufferType=Array;ts.prototype.DefaultInterpolation=kr;ts.prototype.InterpolantFactoryMethodLinear=void 0;ts.prototype.InterpolantFactoryMethodSmooth=void 0;var el=class extends Pn{constructor(t,e,i,s){super(t,e,i,s)}};el.prototype.ValueTypeName="vector";var nl=class{constructor(t,e,i){let s=this,r=!1,o=0,a=0,l,c=[];this.onStart=void 0,this.onLoad=t,this.onProgress=e,this.onError=i,this._abortController=null,this.itemStart=function(h){a++,r===!1&&s.onStart!==void 0&&s.onStart(h,o,a),r=!0},this.itemEnd=function(h){o++,s.onProgress!==void 0&&s.onProgress(h,o,a),o===a&&(r=!1,s.onLoad!==void 0&&s.onLoad())},this.itemError=function(h){s.onError!==void 0&&s.onError(h)},this.resolveURL=function(h){return h=h.normalize("NFC"),l?l(h):h},this.setURLModifier=function(h){return l=h,this},this.addHandler=function(h,f){return c.push(h,f),this},this.removeHandler=function(h){let f=c.indexOf(h);return f!==-1&&c.splice(f,2),this},this.getHandler=function(h){for(let f=0,u=c.length;f<u;f+=2){let d=c[f],_=c[f+1];if(d.global&&(d.lastIndex=0),d.test(h))return _}return null},this.abort=function(){return this.abortController.abort(),this._abortController=null,this}}get abortController(){return this._abortController||(this._abortController=new AbortController),this._abortController}},pd=new nl,il=class{constructor(t){this.manager=t!==void 0?t:pd,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={},this.priority="auto",this.cache="default",typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}load(){}loadAsync(t,e){let i=this;return new Promise(function(s,r){i.load(t,s,e,r)})}parse(){}setCrossOrigin(t){return this.crossOrigin=t,this}setWithCredentials(t){return this.withCredentials=t,this}setPath(t){return this.path=t,this}setResourcePath(t){return this.resourcePath=t,this}setRequestHeader(t){return this.requestHeader=t,this}setPriority(t){return this.priority=t,this}setCache(t){return this.cache=t,this}abort(){return this}};il.DEFAULT_MATERIAL_NAME="__DEFAULT";var po=class extends Je{static registerNode(t){this.prototype._lightNode=t}constructor(t,e=1){super(),this.isLight=!0,this.type="Light",this.color=new ce(t),this.intensity=e}copy(t,e){return super.copy(t,e),this.color.copy(t.color),this.intensity=t.intensity,this}toJSON(t){let e=super.toJSON(t);return e.object.color=this.color.getHex(),e.object.intensity=this.intensity,e}};var sh=new De,_f=new W,xf=new W,mo=class{constructor(t){this.camera=t,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new xt(512,512),this.mapType=wn,this.map=null,this.mapPass=null,this.matrix=new De,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new $i,this._frameExtents=new xt(1,1),this._viewportCount=1,this._viewports=[new He(0,0,1,1)]}getViewportCount(){return this._viewportCount}getCamera(){return this.camera}getFrustum(){return this._frustum}updateMatrices(t){let e=this.camera;_f.setFromMatrixPosition(t.matrixWorld),e.position.copy(_f),xf.setFromMatrixPosition(t.target.matrixWorld),e.lookAt(xf),e.updateMatrixWorld(),this._updateMatrix(e,this.matrix,this._frustum)}_updateMatrix(t,e,i,s){sh.multiplyMatrices(t.projectionMatrix,t.matrixWorldInverse),i.setFromProjectionMatrix(sh,t.coordinateSystem,t.reversedDepth);let r=this._frameExtents,o=s?s.z/r.x:1,a=s?s.w/r.y:1,l=s?s.x/r.x:0,c=s?s.y/r.y:0;t.coordinateSystem===er||t.reversedDepth?e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,1,0,0,0,0,1):e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,.5,.5,0,0,0,1),e.multiply(sh)}getViewport(t){return this._viewports[t]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(t){return this.camera=t.camera.clone(),this.intensity=t.intensity,this.bias=t.bias,this.radius=t.radius,this.autoUpdate=t.autoUpdate,this.needsUpdate=t.needsUpdate,this.normalBias=t.normalBias,this.blurSamples=t.blurSamples,this.mapSize.copy(t.mapSize),this.mapType=t.mapType,this.biasNode=t.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let t={};return t.intensity=this.intensity,t.bias=this.bias,t.normalBias=this.normalBias,t.radius=this.radius,t.blurSamples=this.blurSamples,t.mapSize=this.mapSize.toArray(),t.mapType=this.mapType,t.camera=this.camera.toJSON(!1).object,delete t.camera.matrix,t}},Ma=new W,Sa=new bn,ri=new W,go=class extends Je{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new De,this.projectionMatrix=new De,this.projectionMatrixInverse=new De,this.coordinateSystem=Bn,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(t,e){return super.copy(t,e),this.matrixWorldInverse.copy(t.matrixWorldInverse),this.projectionMatrix.copy(t.projectionMatrix),this.projectionMatrixInverse.copy(t.projectionMatrixInverse),this.coordinateSystem=t.coordinateSystem,this}getWorldDirection(t){return super.getWorldDirection(t).negate()}updateMatrixWorld(t){super.updateMatrixWorld(t),this.matrixWorld.decompose(Ma,Sa,ri),ri.x===1&&ri.y===1&&ri.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ma,Sa,ri.set(1,1,1)).invert()}updateWorldMatrix(t,e,i=!1){super.updateWorldMatrix(t,e,i),this.matrixWorld.decompose(Ma,Sa,ri),ri.x===1&&ri.y===1&&ri.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ma,Sa,ri.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},Wi=new W,yf=new xt,vf=new xt,mn=class extends go{constructor(t=50,e=1,i=.1,s=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=t,this.zoom=1,this.near=i,this.far=s,this.focus=10,this.aspect=e,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.fov=t.fov,this.zoom=t.zoom,this.near=t.near,this.far=t.far,this.focus=t.focus,this.aspect=t.aspect,this.view=t.view===null?null:Object.assign({},t.view),this.filmGauge=t.filmGauge,this.filmOffset=t.filmOffset,this}setFocalLength(t){let e=.5*this.getFilmHeight()/t;this.fov=Na*2*Math.atan(e),this.updateProjectionMatrix()}getFocalLength(){let t=Math.tan(Nc*.5*this.fov);return .5*this.getFilmHeight()/t}getEffectiveFOV(){return Na*2*Math.atan(Math.tan(Nc*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(t,e,i){Wi.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),e.set(Wi.x,Wi.y).multiplyScalar(-t/Wi.z),Wi.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(Wi.x,Wi.y).multiplyScalar(-t/Wi.z)}getViewSize(t,e){return this.getViewBounds(t,yf,vf),e.subVectors(vf,yf)}setViewOffset(t,e,i,s,r,o){this.aspect=t/e,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=this.near,e=t*Math.tan(Nc*.5*this.fov)/this.zoom,i=2*e,s=this.aspect*i,r=-.5*s,o=this.view;if(this.view!==null&&this.view.enabled){let l=o.fullWidth,c=o.fullHeight;r+=o.offsetX*s/l,e-=o.offsetY*i/c,s*=o.width/l,i*=o.height/c}let a=this.filmOffset;a!==0&&(r+=t*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(r,r+s,e,e-i,t,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.fov=this.fov,e.object.zoom=this.zoom,e.object.near=this.near,e.object.far=this.far,e.object.focus=this.focus,e.object.aspect=this.aspect,this.view!==null&&(e.object.view=Object.assign({},this.view)),e.object.filmGauge=this.filmGauge,e.object.filmOffset=this.filmOffset,e}};var dh=class extends mo{constructor(){super(new mn(90,1,.5,500)),this.isPointLightShadow=!0}},_o=class extends po{constructor(t,e,i=0,s=2){super(t,e),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=s,this.shadow=new dh}get power(){return this.intensity*4*Math.PI}set power(t){this.intensity=t/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(t,e){return super.copy(t,e),this.distance=t.distance,this.decay=t.decay,this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.distance=this.distance,e.object.decay=this.decay,e.object.shadow=this.shadow.toJSON(),e}},xo=class extends go{constructor(t=-1,e=1,i=1,s=-1,r=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=t,this.right=e,this.top=i,this.bottom=s,this.near=r,this.far=o,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.left=t.left,this.right=t.right,this.top=t.top,this.bottom=t.bottom,this.near=t.near,this.far=t.far,this.zoom=t.zoom,this.view=t.view===null?null:Object.assign({},t.view),this}setViewOffset(t,e,i,s,r,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=(this.right-this.left)/(2*this.zoom),e=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,s=(this.top+this.bottom)/2,r=i-t,o=i+t,a=s+e,l=s-e;if(this.view!==null&&this.view.enabled){let c=(this.right-this.left)/this.view.fullWidth/this.zoom,h=(this.top-this.bottom)/this.view.fullHeight/this.zoom;r+=c*this.view.offsetX,o=r+c*this.view.width,a-=h*this.view.offsetY,l=a-h*this.view.height}this.projectionMatrix.makeOrthographic(r,o,a,l,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.zoom=this.zoom,e.object.left=this.left,e.object.right=this.right,e.object.top=this.top,e.object.bottom=this.bottom,e.object.near=this.near,e.object.far=this.far,this.view!==null&&(e.object.view=Object.assign({},this.view)),e}},ph=class extends mo{constructor(){super(new xo(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},yo=class extends po{constructor(t,e){super(t,e),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(Je.DEFAULT_UP),this.updateMatrix(),this.target=new Je,this.shadow=new ph}dispose(){super.dispose(),this.shadow.dispose()}copy(t){return super.copy(t),this.target=t.target.clone(),this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.shadow=this.shadow.toJSON(),e.object.target=this.target.uuid,e}};var Js=-90,Ks=1,cr=class extends Je{constructor(t,e,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let s=new mn(Js,Ks,t,e);s.layers=this.layers,this.add(s);let r=new mn(Js,Ks,t,e);r.layers=this.layers,this.add(r);let o=new mn(Js,Ks,t,e);o.layers=this.layers,this.add(o);let a=new mn(Js,Ks,t,e);a.layers=this.layers,this.add(a);let l=new mn(Js,Ks,t,e);l.layers=this.layers,this.add(l);let c=new mn(Js,Ks,t,e);c.layers=this.layers,this.add(c)}updateCoordinateSystem(){let t=this.coordinateSystem,e=this.children.concat(),[i,s,r,o,a,l]=e;for(let c of e)this.remove(c);if(t===Bn)i.up.set(0,1,0),i.lookAt(1,0,0),s.up.set(0,1,0),s.lookAt(-1,0,0),r.up.set(0,0,-1),r.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),l.up.set(0,1,0),l.lookAt(0,0,-1);else if(t===er)i.up.set(0,-1,0),i.lookAt(-1,0,0),s.up.set(0,-1,0),s.lookAt(1,0,0),r.up.set(0,0,1),r.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),l.up.set(0,-1,0),l.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+t);for(let c of e)this.add(c),c.updateMatrixWorld()}update(t,e){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:s}=this;this.coordinateSystem!==t.coordinateSystem&&(this.coordinateSystem=t.coordinateSystem,this.updateCoordinateSystem());let[r,o,a,l,c,h]=this.children,f=t.getRenderTarget(),u=t.getActiveCubeFace(),d=t.getActiveMipmapLevel(),_=t.xr.enabled;t.xr.enabled=!1;let S=i.texture.mipmapsAutoUpdate;i.texture.mipmapsAutoUpdate=!1;let m=!1;t.isWebGLRenderer===!0?m=t.state.buffers.depth.getReversed():m=t.reversedDepthBuffer,t.setRenderTarget(i,0,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,r),t.setRenderTarget(i,1,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,o),t.setRenderTarget(i,2,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,a),t.setRenderTarget(i,3,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,l),t.setRenderTarget(i,4,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,c),i.texture.mipmapsAutoUpdate=S,t.setRenderTarget(i,5,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,h),t.setRenderTarget(f,u,d),t.xr.enabled=_,i.texture.needsPMREMUpdate=!0}},sl=class extends mn{constructor(t=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=t,this.perCameraFrustumCulled=!1}};var Xh="\\[\\]\\.:\\/",Jm=new RegExp("["+Xh+"]","g"),qh="[^"+Xh+"]",Km="[^"+Xh.replace("\\.","")+"]",Qm=/((?:WC+[\/:])*)/.source.replace("WC",qh),jm=/(WCOD+)?/.source.replace("WCOD",Km),tg=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",qh),eg=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",qh),ng=new RegExp("^"+Qm+jm+tg+eg+"$"),ig=["material","materials","bones","map"],mh=class{constructor(t,e,i){let s=i||ke.parseTrackName(e);this._targetGroup=t,this._bindings=t.subscribe_(e,s)}getValue(t,e){this.bind();let i=this._targetGroup.nCachedObjects_,s=this._bindings[i];s!==void 0&&s.getValue(t,e)}setValue(t,e){let i=this._bindings;for(let s=this._targetGroup.nCachedObjects_,r=i.length;s!==r;++s)i[s].setValue(t,e)}bind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].bind()}unbind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].unbind()}},ke=class n{constructor(t,e,i){this.path=e,this.parsedPath=i||n.parseTrackName(e),this.node=n.findNode(t,this.parsedPath.nodeName),this.rootNode=t,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(t,e,i){return t&&t.isAnimationObjectGroup?new n.Composite(t,e,i):new n(t,e,i)}static sanitizeNodeName(t){return t.replace(/\s/g,"_").replace(Jm,"")}static parseTrackName(t){let e=ng.exec(t);if(e===null)throw new Error("THREE.PropertyBinding: Cannot parse trackName: "+t);let i={nodeName:e[2],objectName:e[3],objectIndex:e[4],propertyName:e[5],propertyIndex:e[6]},s=i.nodeName&&i.nodeName.lastIndexOf(".");if(s!==void 0&&s!==-1){let r=i.nodeName.substring(s+1);ig.indexOf(r)!==-1&&(i.nodeName=i.nodeName.substring(0,s),i.objectName=r)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("THREE.PropertyBinding: can not parse propertyName from trackName: "+t);return i}static findNode(t,e){if(e===void 0||e===""||e==="."||e===-1||e===t.name||e===t.uuid)return t;if(t.skeleton){let i=t.skeleton.getBoneByName(e);if(i!==void 0)return i}if(t.children){let i=function(r){for(let o=0;o<r.length;o++){let a=r[o];if(a.name===e||a.uuid===e)return a;let l=i(a.children);if(l)return l}return null},s=i(t.children);if(s)return s}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(t,e){t[e]=this.targetObject[this.propertyName]}_getValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)t[e++]=i[s]}_getValue_arrayElement(t,e){t[e]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(t,e){this.resolvedProperty.toArray(t,e)}_setValue_direct(t,e){this.targetObject[this.propertyName]=t[e]}_setValue_direct_setNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++]}_setValue_array_setNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(t,e){this.resolvedProperty[this.propertyIndex]=t[e]}_setValue_arrayElement_setNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(t,e){this.resolvedProperty.fromArray(t,e)}_setValue_fromArray_setNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(t,e){this.bind(),this.getValue(t,e)}_setValue_unbound(t,e){this.bind(),this.setValue(t,e)}bind(){let t=this.node,e=this.parsedPath,i=e.objectName,s=e.propertyName,r=e.propertyIndex;if(t||(t=n.findNode(this.rootNode,e.nodeName),this.node=t),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!t){jt("PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let c=e.objectIndex;switch(i){case"materials":if(!t.material){ne("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.materials){ne("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}t=t.material.materials;break;case"bones":if(!t.skeleton){ne("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}t=t.skeleton.bones;for(let h=0;h<t.length;h++)if(t[h].name===c){c=h;break}break;case"map":if("map"in t){t=t.map;break}if(!t.material){ne("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.map){ne("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}t=t.material.map;break;default:if(t[i]===void 0){ne("PropertyBinding: Can not bind to objectName of node undefined.",this);return}t=t[i]}if(c!==void 0){if(t[c]===void 0){ne("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,t);return}t=t[c]}}let o=t[s];if(o===void 0){let c=e.nodeName;ne("PropertyBinding: Trying to update property for track: "+c+"."+s+" but it wasn't found.",t);return}let a=this.Versioning.None;this.targetObject=t,t.isMaterial===!0?a=this.Versioning.NeedsUpdate:t.isObject3D===!0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let l=this.BindingType.Direct;if(r!==void 0){if(s==="morphTargetInfluences"){if(!t.geometry){ne("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!t.geometry.morphAttributes){ne("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}t.morphTargetDictionary[r]!==void 0&&(r=t.morphTargetDictionary[r])}l=this.BindingType.ArrayElement,this.resolvedProperty=o,this.propertyIndex=r}else o.fromArray!==void 0&&o.toArray!==void 0?(l=this.BindingType.HasFromToArray,this.resolvedProperty=o):Array.isArray(o)?(l=this.BindingType.EntireArray,this.resolvedProperty=o):this.propertyName=s;this.getValue=this.GetterByBindingType[l],this.setValue=this.SetterByBindingTypeAndVersioning[l][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};ke.Composite=mh;ke.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};ke.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};ke.prototype.GetterByBindingType=[ke.prototype._getValue_direct,ke.prototype._getValue_array,ke.prototype._getValue_arrayElement,ke.prototype._getValue_toArray];ke.prototype.SetterByBindingTypeAndVersioning=[[ke.prototype._setValue_direct,ke.prototype._setValue_direct_setNeedsUpdate,ke.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_array,ke.prototype._setValue_array_setNeedsUpdate,ke.prototype._setValue_array_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_arrayElement,ke.prototype._setValue_arrayElement_setNeedsUpdate,ke.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_fromArray,ke.prototype._setValue_fromArray_setNeedsUpdate,ke.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var Dv=new Float32Array(1);var Mf=new De,vo=class{constructor(t,e,i=0,s=1/0){this.ray=new qr(t,e),this.near=i,this.far=s,this.camera=null,this.layers=new sr,this.params={Mesh:{},Line:{threshold:1},LOD:{},Points:{threshold:1},Sprite:{}}}set(t,e){this.ray.set(t,e)}setFromCamera(t,e){e.isPerspectiveCamera?(this.ray.origin.setFromMatrixPosition(e.matrixWorld),this.ray.direction.set(t.x,t.y,.5).unproject(e).sub(this.ray.origin).normalize(),this.camera=e):e.isOrthographicCamera?(this.ray.origin.set(t.x,t.y,e.projectionMatrix.elements[14]).unproject(e),this.ray.direction.set(0,0,-1).transformDirection(e.matrixWorld),this.camera=e):ne("Raycaster: Unsupported camera type: "+e.type)}setFromXRController(t){return Mf.identity().extractRotation(t.matrixWorld),this.ray.origin.setFromMatrixPosition(t.matrixWorld),this.ray.direction.set(0,0,-1).applyMatrix4(Mf),this}intersectObject(t,e=!0,i=[]){return gh(t,this,i,e),i.sort(Sf),i}intersectObjects(t,e=!0,i=[]){for(let s=0,r=t.length;s<r;s++)gh(t[s],this,i,e);return i.sort(Sf),i}};function Sf(n,t){return n.distance-t.distance}function gh(n,t,e,i){let s=!0;if(n.layers.test(t.layers)&&n.raycast(t,e)===!1&&(s=!1),s===!0&&i===!0){let r=n.children;for(let o=0,a=r.length;o<a;o++)gh(r[o],t,e,!0)}}var Qh=class Qh{constructor(t,e,i,s){this.elements=[1,0,0,1],t!==void 0&&this.set(t,e,i,s)}identity(){return this.set(1,0,0,1),this}fromArray(t,e=0){for(let i=0;i<4;i++)this.elements[i]=t[i+e];return this}set(t,e,i,s){let r=this.elements;return r[0]=t,r[2]=e,r[1]=i,r[3]=s,this}};Qh.prototype.isMatrix2=!0;var _h=Qh;function Yh(n,t,e,i){let s=sg(i);switch(e){case Uh:return n*t;case dl:return n*t/s.components*s.byteLength;case pl:return n*t/s.components*s.byteLength;case ns:return n*t*2/s.components*s.byteLength;case ml:return n*t*2/s.components*s.byteLength;case Fh:return n*t*3/s.components*s.byteLength;case Kn:return n*t*4/s.components*s.byteLength;case gl:return n*t*4/s.components*s.byteLength;case wo:case To:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case Eo:case Ao:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case xl:case vl:return Math.max(n,16)*Math.max(t,8)/4;case _l:case yl:return Math.max(n,8)*Math.max(t,8)/2;case Ml:case Sl:case wl:case Tl:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case bl:case Ro:case El:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Al:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Rl:return Math.floor((n+4)/5)*Math.floor((t+3)/4)*16;case Cl:return Math.floor((n+4)/5)*Math.floor((t+4)/5)*16;case Pl:return Math.floor((n+5)/6)*Math.floor((t+4)/5)*16;case Il:return Math.floor((n+5)/6)*Math.floor((t+5)/6)*16;case Ll:return Math.floor((n+7)/8)*Math.floor((t+4)/5)*16;case Dl:return Math.floor((n+7)/8)*Math.floor((t+5)/6)*16;case Nl:return Math.floor((n+7)/8)*Math.floor((t+7)/8)*16;case Ul:return Math.floor((n+9)/10)*Math.floor((t+4)/5)*16;case Fl:return Math.floor((n+9)/10)*Math.floor((t+5)/6)*16;case Ol:return Math.floor((n+9)/10)*Math.floor((t+7)/8)*16;case Bl:return Math.floor((n+9)/10)*Math.floor((t+9)/10)*16;case kl:return Math.floor((n+11)/12)*Math.floor((t+9)/10)*16;case zl:return Math.floor((n+11)/12)*Math.floor((t+11)/12)*16;case Hl:case Gl:case Vl:return Math.ceil(n/4)*Math.ceil(t/4)*16;case Wl:case Xl:return Math.ceil(n/4)*Math.ceil(t/4)*8;case Co:case ql:return Math.ceil(n/4)*Math.ceil(t/4)*16}throw new Error(`Unable to determine texture byte length for ${e} format.`)}function sg(n){switch(n){case wn:case Ih:return{byteLength:1,components:1};case dr:case Lh:case Jn:return{byteLength:2,components:1};case ul:case fl:return{byteLength:2,components:4};case Zn:case hl:case zn:return{byteLength:4,components:1};case Dh:case Nh:return{byteLength:4,components:3}}throw new Error(`THREE.TextureUtils: Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"187"}}));typeof window<"u"&&(window.__THREE__?jt("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="187");function Fd(){let n=null,t=!1,e=null,i=null;function s(r,o){i=n.requestAnimationFrame(s),e(r,o)}return{start:function(){t!==!0&&e!==null&&n!==null&&(i=n.requestAnimationFrame(s),t=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),t=!1},setAnimationLoop:function(r){e=r},setContext:function(r){n=r}}}function og(n){let t=new WeakMap;function e(a,l){let c=a.array,h=a.usage,f=c.byteLength,u=n.createBuffer();n.bindBuffer(l,u),n.bufferData(l,c,h),a.onUploadCallback();let d;if(c instanceof Float32Array)d=n.FLOAT;else if(typeof Float16Array<"u"&&c instanceof Float16Array)d=n.HALF_FLOAT;else if(c instanceof Uint16Array)a.isFloat16BufferAttribute?d=n.HALF_FLOAT:d=n.UNSIGNED_SHORT;else if(c instanceof Int16Array)d=n.SHORT;else if(c instanceof Uint32Array)d=n.UNSIGNED_INT;else if(c instanceof Int32Array)d=n.INT;else if(c instanceof Int8Array)d=n.BYTE;else if(c instanceof Uint8Array)d=n.UNSIGNED_BYTE;else if(c instanceof Uint8ClampedArray)d=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+c);return{buffer:u,type:d,bytesPerElement:c.BYTES_PER_ELEMENT,version:a.version,size:f}}function i(a,l,c){let h=l.array,f=l.updateRanges;if(n.bindBuffer(c,a),f.length===0)n.bufferSubData(c,0,h);else{f.sort((d,_)=>d.start-_.start);let u=0;for(let d=1;d<f.length;d++){let _=f[u],S=f[d];S.start<=_.start+_.count+1?_.count=Math.max(_.count,S.start+S.count-_.start):(++u,f[u]=S)}f.length=u+1;for(let d=0,_=f.length;d<_;d++){let S=f[d];n.bufferSubData(c,S.start*h.BYTES_PER_ELEMENT,h,S.start,S.count)}l.clearUpdateRanges()}l.onUploadCallback()}function s(a){return a.isInterleavedBufferAttribute&&(a=a.data),t.get(a)}function r(a){a.isInterleavedBufferAttribute&&(a=a.data);let l=t.get(a);l&&(n.deleteBuffer(l.buffer),t.delete(a))}function o(a,l){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let h=t.get(a);(!h||h.version<a.version)&&t.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let c=t.get(a);if(c===void 0)t.set(a,e(a,l));else if(c.version<a.version){if(c.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(c.buffer,a,l),c.version=a.version}}return{get:s,remove:r,update:o}}var ag=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,lg=`#ifdef USE_ALPHAHASH
	const float ALPHA_HASH_SCALE = 0.05;
	float hash2D( vec2 value ) {
		return fract( 1.0e4 * sin( 17.0 * value.x + 0.1 * value.y ) * ( 0.1 + abs( sin( 13.0 * value.y + value.x ) ) ) );
	}
	float hash3D( vec3 value ) {
		return hash2D( vec2( hash2D( value.xy ), value.z ) );
	}
	float getAlphaHashThreshold( vec3 position ) {
		float maxDeriv = max(
			length( dFdx( position.xyz ) ),
			length( dFdy( position.xyz ) )
		);
		float pixScale = 1.0 / ( ALPHA_HASH_SCALE * maxDeriv );
		vec2 pixScales = vec2(
			exp2( floor( log2( pixScale ) ) ),
			exp2( ceil( log2( pixScale ) ) )
		);
		vec2 alpha = vec2(
			hash3D( floor( pixScales.x * position.xyz ) ),
			hash3D( floor( pixScales.y * position.xyz ) )
		);
		float lerpFactor = fract( log2( pixScale ) );
		float x = ( 1.0 - lerpFactor ) * alpha.x + lerpFactor * alpha.y;
		float a = min( lerpFactor, 1.0 - lerpFactor );
		vec3 cases = vec3(
			x * x / ( 2.0 * a * ( 1.0 - a ) ),
			( x - 0.5 * a ) / ( 1.0 - a ),
			1.0 - ( ( 1.0 - x ) * ( 1.0 - x ) / ( 2.0 * a * ( 1.0 - a ) ) )
		);
		float threshold = ( x < ( 1.0 - a ) )
			? ( ( x < a ) ? cases.x : cases.y )
			: cases.z;
		return clamp( threshold , 1.0e-6, 1.0 );
	}
#endif`,cg=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,hg=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,ug=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,fg=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,dg=`#ifdef USE_AOMAP
	float ambientOcclusion = ( texture2D( aoMap, vAoMapUv ).r - 1.0 ) * aoMapIntensity + 1.0;
	reflectedLight.indirectDiffuse *= ambientOcclusion;
	#if defined( USE_CLEARCOAT ) 
		clearcoatSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_SHEEN ) 
		sheenSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD )
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		reflectedLight.indirectSpecular *= computeSpecularOcclusion( dotNV, ambientOcclusion, material.roughness );
	#endif
#endif`,pg=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,mg=`#ifdef USE_BATCHING
	#if ! defined( GL_ANGLE_multi_draw )
	#define gl_DrawID _gl_DrawID
	uniform int _gl_DrawID;
	#endif
	uniform highp sampler2D batchingTexture;
	uniform highp usampler2D batchingIdTexture;
	mat4 getBatchingMatrix( const in float i ) {
		int size = textureSize( batchingTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( batchingTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( batchingTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( batchingTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( batchingTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
	float getIndirectIndex( const in int i ) {
		int size = textureSize( batchingIdTexture, 0 ).x;
		int x = i % size;
		int y = i / size;
		return float( texelFetch( batchingIdTexture, ivec2( x, y ), 0 ).r );
	}
#endif
#ifdef USE_BATCHING_COLOR
	uniform sampler2D batchingColorTexture;
	vec4 getBatchingColor( const in float i ) {
		int size = textureSize( batchingColorTexture, 0 ).x;
		int j = int( i );
		int x = j % size;
		int y = j / size;
		return texelFetch( batchingColorTexture, ivec2( x, y ), 0 );
	}
#endif`,gg=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,_g=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,xg=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,yg=`float G_BlinnPhong_Implicit( ) {
	return 0.25;
}
float D_BlinnPhong( const in float shininess, const in float dotNH ) {
	return RECIPROCAL_PI * ( shininess * 0.5 + 1.0 ) * pow( dotNH, shininess );
}
vec3 BRDF_BlinnPhong( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 specularColor, const in float shininess ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( specularColor, 1.0, dotVH );
	float G = G_BlinnPhong_Implicit( );
	float D = D_BlinnPhong( shininess, dotNH );
	return F * ( G * D );
} // validated`,vg=`#ifdef USE_IRIDESCENCE
	const mat3 XYZ_TO_REC709 = mat3(
		 3.2404542, -0.9692660,  0.0556434,
		-1.5371385,  1.8760108, -0.2040259,
		-0.4985314,  0.0415560,  1.0572252
	);
	vec3 Fresnel0ToIor( vec3 fresnel0 ) {
		vec3 sqrtF0 = sqrt( fresnel0 );
		return ( vec3( 1.0 ) + sqrtF0 ) / ( vec3( 1.0 ) - sqrtF0 );
	}
	vec3 IorToFresnel0( vec3 transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - vec3( incidentIor ) ) / ( transmittedIor + vec3( incidentIor ) ) );
	}
	float IorToFresnel0( float transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - incidentIor ) / ( transmittedIor + incidentIor ));
	}
	vec3 evalSensitivity( float OPD, vec3 shift ) {
		float phase = 2.0 * PI * OPD * 1.0e-9;
		vec3 val = vec3( 5.4856e-13, 4.4201e-13, 5.2481e-13 );
		vec3 pos = vec3( 1.6810e+06, 1.7953e+06, 2.2084e+06 );
		vec3 var = vec3( 4.3278e+09, 9.3046e+09, 6.6121e+09 );
		vec3 xyz = val * sqrt( 2.0 * PI * var ) * cos( pos * phase + shift ) * exp( - pow2( phase ) * var );
		xyz.x += 9.7470e-14 * sqrt( 2.0 * PI * 4.5282e+09 ) * cos( 2.2399e+06 * phase + shift[ 0 ] ) * exp( - 4.5282e+09 * pow2( phase ) );
		xyz /= 1.0685e-7;
		vec3 rgb = XYZ_TO_REC709 * xyz;
		return rgb;
	}
	vec3 evalIridescence( float outsideIOR, float eta2, float cosTheta1, float thinFilmThickness, vec3 baseF0 ) {
		vec3 I;
		float iridescenceIOR = mix( outsideIOR, eta2, smoothstep( 0.0, 0.03, thinFilmThickness ) );
		float sinTheta2Sq = pow2( outsideIOR / iridescenceIOR ) * ( 1.0 - pow2( cosTheta1 ) );
		float cosTheta2Sq = 1.0 - sinTheta2Sq;
		if ( cosTheta2Sq < 0.0 ) {
			return vec3( 1.0 );
		}
		float cosTheta2 = sqrt( cosTheta2Sq );
		float R0 = IorToFresnel0( iridescenceIOR, outsideIOR );
		float R12 = F_Schlick( R0, 1.0, cosTheta1 );
		float T121 = 1.0 - R12;
		float phi12 = 0.0;
		if ( iridescenceIOR < outsideIOR ) phi12 = PI;
		float phi21 = PI - phi12;
		vec3 baseIOR = Fresnel0ToIor( clamp( baseF0, 0.0, 0.9999 ) );		vec3 R1 = IorToFresnel0( baseIOR, iridescenceIOR );
		vec3 R23 = F_Schlick( R1, 1.0, cosTheta2 );
		vec3 phi23 = vec3( 0.0 );
		if ( baseIOR[ 0 ] < iridescenceIOR ) phi23[ 0 ] = PI;
		if ( baseIOR[ 1 ] < iridescenceIOR ) phi23[ 1 ] = PI;
		if ( baseIOR[ 2 ] < iridescenceIOR ) phi23[ 2 ] = PI;
		float OPD = 2.0 * iridescenceIOR * thinFilmThickness * cosTheta2;
		vec3 phi = vec3( phi21 ) + phi23;
		vec3 R123 = clamp( R12 * R23, 1e-5, 0.9999 );
		vec3 r123 = sqrt( R123 );
		vec3 Rs = pow2( T121 ) * R23 / ( vec3( 1.0 ) - R123 );
		vec3 C0 = R12 + Rs;
		I = C0;
		vec3 Cm = Rs - T121;
		for ( int m = 1; m <= 2; ++ m ) {
			Cm *= r123;
			vec3 Sm = 2.0 * evalSensitivity( float( m ) * OPD, float( m ) * phi );
			I += Cm * Sm;
		}
		return max( I, vec3( 0.0 ) );
	}
#endif`,Mg=`#ifdef USE_BUMPMAP
	uniform sampler2D bumpMap;
	uniform float bumpScale;
	vec2 dHdxy_fwd() {
		vec2 dSTdx = dFdx( vBumpMapUv );
		vec2 dSTdy = dFdy( vBumpMapUv );
		float Hll = bumpScale * texture2D( bumpMap, vBumpMapUv ).x;
		float dBx = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdx ).x - Hll;
		float dBy = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdy ).x - Hll;
		return vec2( dBx, dBy );
	}
	vec3 perturbNormalArb( vec3 surf_pos, vec3 surf_norm, vec2 dHdxy, float faceDirection ) {
		vec3 vSigmaX = normalize( dFdx( surf_pos.xyz ) );
		vec3 vSigmaY = normalize( dFdy( surf_pos.xyz ) );
		vec3 vN = surf_norm;
		vec3 R1 = cross( vSigmaY, vN );
		vec3 R2 = cross( vN, vSigmaX );
		float fDet = dot( vSigmaX, R1 ) * faceDirection;
		vec3 vGrad = sign( fDet ) * ( dHdxy.x * R1 + dHdxy.y * R2 );
		return normalize( abs( fDet ) * surf_norm - vGrad );
	}
#endif`,Sg=`#if NUM_CLIPPING_PLANES > 0
	vec4 plane;
	#ifdef ALPHA_TO_COVERAGE
		float distanceToPlane, distanceGradient;
		float clipOpacity = 1.0;
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
			distanceGradient = fwidth( distanceToPlane ) / 2.0;
			clipOpacity *= smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			if ( clipOpacity == 0.0 ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			float unionClipOpacity = 1.0;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
				distanceGradient = fwidth( distanceToPlane ) / 2.0;
				unionClipOpacity *= 1.0 - smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			}
			#pragma unroll_loop_end
			clipOpacity *= 1.0 - unionClipOpacity;
		#endif
		diffuseColor.a *= clipOpacity;
		if ( diffuseColor.a == 0.0 ) discard;
	#else
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			if ( dot( vClipPosition, plane.xyz ) > plane.w ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			bool clipped = true;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				clipped = ( dot( vClipPosition, plane.xyz ) > plane.w ) && clipped;
			}
			#pragma unroll_loop_end
			if ( clipped ) discard;
		#endif
	#endif
#endif`,bg=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,wg=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,Tg=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,Eg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,Ag=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,Rg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,Cg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	vColor = vec4( 1.0 );
#endif
#ifdef USE_COLOR_ALPHA
	vColor *= color;
#elif defined( USE_COLOR )
	vColor.rgb *= color;
#endif
#ifdef USE_INSTANCING_COLOR
	vColor.rgb *= instanceColor.rgb;
#endif
#ifdef USE_BATCHING_COLOR
	vColor *= getBatchingColor( getIndirectIndex( gl_DrawID ) );
#endif`,Pg=`#define PI 3.141592653589793
#define PI2 6.283185307179586
#define PI_HALF 1.5707963267948966
#define RECIPROCAL_PI 0.3183098861837907
#define RECIPROCAL_PI2 0.15915494309189535
#define EPSILON 1e-6
#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
#define whiteComplement( a ) ( 1.0 - saturate( a ) )
float pow2( const in float x ) { return x*x; }
vec3 pow2( const in vec3 x ) { return x*x; }
float pow3( const in float x ) { return x*x*x; }
float pow4( const in float x ) { float x2 = x*x; return x2*x2; }
float max3( const in vec3 v ) { return max( max( v.x, v.y ), v.z ); }
float average( const in vec3 v ) { return dot( v, vec3( 0.3333333 ) ); }
highp float rand( const in vec2 uv ) {
	const highp float a = 12.9898, b = 78.233, c = 43758.5453;
	highp float dt = dot( uv.xy, vec2( a,b ) ), sn = mod( dt, PI );
	return fract( sin( sn ) * c );
}
#ifdef HIGH_PRECISION
	float precisionSafeLength( vec3 v ) { return length( v ); }
#else
	float precisionSafeLength( vec3 v ) {
		float maxComponent = max3( abs( v ) );
		return length( v / maxComponent ) * maxComponent;
	}
#endif
struct IncidentLight {
	vec3 color;
	vec3 direction;
	bool visible;
};
struct ReflectedLight {
	vec3 directDiffuse;
	vec3 directSpecular;
	vec3 indirectDiffuse;
	vec3 indirectSpecular;
};
#ifdef USE_ALPHAHASH
	varying vec3 vPosition;
#endif
vec3 transformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );
}
#define inverseTransformDirection transformDirectionByInverseViewMatrix
vec3 transformNormalByInverseViewMatrix( in vec3 normal, in mat4 viewMatrix ) {
	return normalize( ( vec4( normal, 0.0 ) * viewMatrix ).xyz );
}
vec3 transformDirectionByInverseViewMatrix( in vec3 dir, in mat4 viewMatrix ) {
	return normalize( ( vec4( dir, 0.0 ) * viewMatrix ).xyz );
}
bool isPerspectiveMatrix( mat4 m ) {
	return m[ 2 ][ 3 ] == - 1.0;
}
vec2 equirectUv( in vec3 dir ) {
	float u = atan( dir.z, dir.x ) * RECIPROCAL_PI2 + 0.5;
	float v = asin( clamp( dir.y, - 1.0, 1.0 ) ) * RECIPROCAL_PI + 0.5;
	return vec2( u, v );
}
vec3 BRDF_Lambert( const in vec3 diffuseColor ) {
	return RECIPROCAL_PI * diffuseColor;
}
vec3 F_Schlick( const in vec3 f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
}
float F_Schlick( const in float f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
} // validated`,Ig=`vec3 transformedNormal = objectNormal;
#ifdef USE_TANGENT
	vec3 transformedTangent = objectTangent;
#endif
#ifdef USE_BATCHING
	mat3 bm = mat3( batchingMatrix );
	transformedNormal /= vec3( dot( bm[ 0 ], bm[ 0 ] ), dot( bm[ 1 ], bm[ 1 ] ), dot( bm[ 2 ], bm[ 2 ] ) );
	transformedNormal = bm * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = bm * transformedTangent;
	#endif
#endif
#ifdef USE_INSTANCING
	mat3 im = mat3( instanceMatrix );
	transformedNormal /= vec3( dot( im[ 0 ], im[ 0 ] ), dot( im[ 1 ], im[ 1 ] ), dot( im[ 2 ], im[ 2 ] ) );
	transformedNormal = im * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = im * transformedTangent;
	#endif
#endif
transformedNormal = normalMatrix * transformedNormal;
#ifdef FLIP_SIDED
	transformedNormal = - transformedNormal;
#endif
#ifdef USE_TANGENT
	transformedTangent = ( modelViewMatrix * vec4( transformedTangent, 0.0 ) ).xyz;
#endif`,Lg=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,Dg=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,Ng=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,Ug=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,Fg="gl_FragColor = linearToOutputTexel( gl_FragColor );",Og=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,Bg=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vec3 cameraToFrag;
		if ( isOrthographic ) {
			cameraToFrag = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToFrag = normalize( vWorldPosition - cameraPosition );
		}
		vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vec3 reflectVec = reflect( cameraToFrag, worldNormal );
		#else
			vec3 reflectVec = refract( cameraToFrag, worldNormal, refractionRatio );
		#endif
	#else
		vec3 reflectVec = vReflect;
	#endif
	#ifdef ENVMAP_TYPE_CUBE
		vec4 envColor = textureCube( envMap, envMapRotation * reflectVec );
		#ifdef ENVMAP_BLENDING_MULTIPLY
			outgoingLight = mix( outgoingLight, outgoingLight * envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_MIX )
			outgoingLight = mix( outgoingLight, envColor.xyz, specularStrength * reflectivity );
		#elif defined( ENVMAP_BLENDING_ADD )
			outgoingLight += envColor.xyz * specularStrength * reflectivity;
		#endif
	#endif
#endif`,kg=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	uniform samplerCube envMap;
	#ifdef ENVMAP_TYPE_PMREM
		float roughnessToMip( const in float roughness ) {
			float r = clamp( roughness, 0.0, 1.0 );
			return ENVMAP_MAX_LOD * r * ( 2.0 - r );
		}
	#endif
#endif`,zg=`#ifdef USE_ENVMAP
	uniform float reflectivity;
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		varying vec3 vWorldPosition;
		uniform float refractionRatio;
	#else
		varying vec3 vReflect;
	#endif
#endif`,Hg=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,Gg=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vWorldPosition = worldPosition.xyz;
	#else
		vec3 cameraToVertex;
		if ( isOrthographic ) {
			cameraToVertex = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToVertex = normalize( worldPosition.xyz - cameraPosition );
		}
		vec3 worldNormal = transformNormalByInverseViewMatrix( transformedNormal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vReflect = reflect( cameraToVertex, worldNormal );
		#else
			vReflect = refract( cameraToVertex, worldNormal, refractionRatio );
		#endif
	#endif
#endif`,Vg=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,Wg=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,Xg=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,qg=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,Yg=`#ifdef USE_GRADIENTMAP
	uniform sampler2D gradientMap;
#endif
vec3 getGradientIrradiance( vec3 normal, vec3 lightDirection ) {
	float dotNL = dot( normal, lightDirection );
	vec2 coord = vec2( dotNL * 0.5 + 0.5, 0.0 );
	#ifdef USE_GRADIENTMAP
		return vec3( texture2D( gradientMap, coord ).r );
	#else
		vec2 fw = fwidth( coord ) * 0.5;
		return mix( vec3( 0.7 ), vec3( 1.0 ), smoothstep( 0.7 - fw.x, 0.7 + fw.x, coord.x ) );
	#endif
}`,$g=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,Zg=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,Jg=`varying vec3 vViewPosition;
struct LambertMaterial {
	vec3 diffuseColor;
	float specularStrength;
};
void RE_Direct_Lambert( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Lambert( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Lambert
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,Kg=`uniform bool receiveShadow;
uniform vec3 ambientLightColor;
#if defined( USE_LIGHT_PROBES )
	uniform vec3 lightProbe[ 9 ];
#endif
vec3 shGetIrradianceAt( in vec3 normal, in vec3 shCoefficients[ 9 ] ) {
	float x = normal.x, y = normal.y, z = normal.z;
	vec3 result = shCoefficients[ 0 ] * 0.886227;
	result += shCoefficients[ 1 ] * 2.0 * 0.511664 * y;
	result += shCoefficients[ 2 ] * 2.0 * 0.511664 * z;
	result += shCoefficients[ 3 ] * 2.0 * 0.511664 * x;
	result += shCoefficients[ 4 ] * 2.0 * 0.429043 * x * y;
	result += shCoefficients[ 5 ] * 2.0 * 0.429043 * y * z;
	result += shCoefficients[ 6 ] * ( 0.743125 * z * z - 0.247708 );
	result += shCoefficients[ 7 ] * 2.0 * 0.429043 * x * z;
	result += shCoefficients[ 8 ] * 0.429043 * ( x * x - y * y );
	return result;
}
vec3 getLightProbeIrradiance( const in vec3 lightProbe[ 9 ], const in vec3 normal ) {
	vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
	vec3 irradiance = shGetIrradianceAt( worldNormal, lightProbe );
	return irradiance;
}
vec3 getAmbientLightIrradiance( const in vec3 ambientLightColor ) {
	vec3 irradiance = ambientLightColor;
	return irradiance;
}
float getDistanceAttenuation( const in float lightDistance, const in float cutoffDistance, const in float decayExponent ) {
	float distanceFalloff = 1.0 / max( pow( lightDistance, decayExponent ), 0.01 );
	if ( cutoffDistance > 0.0 ) {
		distanceFalloff *= pow2( saturate( 1.0 - pow4( lightDistance / cutoffDistance ) ) );
	}
	return distanceFalloff;
}
float getSpotAttenuation( const in float coneCosine, const in float penumbraCosine, const in float angleCosine ) {
	return smoothstep( coneCosine, penumbraCosine, angleCosine );
}
#if NUM_SUN_LIGHTS > 0
	struct SunLight {
		vec3 direction;
		vec3 color;
	};
	uniform SunLight sunLights[ NUM_SUN_LIGHTS ];
	void getSunLightInfo( const in SunLight sunLight, out IncidentLight light ) {
		light.color = sunLight.color;
		light.direction = sunLight.direction;
		light.visible = true;
	}
#endif
#if NUM_DIR_LIGHTS > 0
	struct DirectionalLight {
		vec3 direction;
		vec3 color;
	};
	uniform DirectionalLight directionalLights[ NUM_DIR_LIGHTS ];
	void getDirectionalLightInfo( const in DirectionalLight directionalLight, out IncidentLight light ) {
		light.color = directionalLight.color;
		light.direction = directionalLight.direction;
		light.visible = true;
	}
#endif
#if NUM_POINT_LIGHTS > 0
	struct PointLight {
		vec3 position;
		vec3 color;
		float distance;
		float decay;
	};
	uniform PointLight pointLights[ NUM_POINT_LIGHTS ];
	void getPointLightInfo( const in PointLight pointLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = pointLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float lightDistance = length( lVector );
		light.color = pointLight.color;
		light.color *= getDistanceAttenuation( lightDistance, pointLight.distance, pointLight.decay );
		light.visible = ( light.color != vec3( 0.0 ) );
	}
#endif
#if NUM_SPOT_LIGHTS > 0
	struct SpotLight {
		vec3 position;
		vec3 direction;
		vec3 color;
		float distance;
		float decay;
		float coneCos;
		float penumbraCos;
	};
	uniform SpotLight spotLights[ NUM_SPOT_LIGHTS ];
	void getSpotLightInfo( const in SpotLight spotLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = spotLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float angleCos = dot( light.direction, spotLight.direction );
		float spotAttenuation = getSpotAttenuation( spotLight.coneCos, spotLight.penumbraCos, angleCos );
		if ( spotAttenuation > 0.0 ) {
			float lightDistance = length( lVector );
			light.color = spotLight.color * spotAttenuation;
			light.color *= getDistanceAttenuation( lightDistance, spotLight.distance, spotLight.decay );
			light.visible = ( light.color != vec3( 0.0 ) );
		} else {
			light.color = vec3( 0.0 );
			light.visible = false;
		}
	}
#endif
#if NUM_RECT_AREA_LIGHTS > 0
	struct RectAreaLight {
		vec3 color;
		vec3 position;
		vec3 halfWidth;
		vec3 halfHeight;
	};
	uniform sampler2D ltc_1;	uniform sampler2D ltc_2;
	uniform RectAreaLight rectAreaLights[ NUM_RECT_AREA_LIGHTS ];
#endif
#if NUM_HEMI_LIGHTS > 0
	struct HemisphereLight {
		vec3 direction;
		vec3 skyColor;
		vec3 groundColor;
	};
	uniform HemisphereLight hemisphereLights[ NUM_HEMI_LIGHTS ];
	vec3 getHemisphereLightIrradiance( const in HemisphereLight hemiLight, const in vec3 normal ) {
		float dotNL = dot( normal, hemiLight.direction );
		float hemiDiffuseWeight = 0.5 * dotNL + 0.5;
		vec3 irradiance = mix( hemiLight.groundColor, hemiLight.skyColor, hemiDiffuseWeight );
		return irradiance;
	}
#endif
#include <lightprobes_pars_fragment>`,Qg=`#ifdef USE_ENVMAP
	vec3 getIBLIrradiance( const in vec3 normal ) {
		#ifdef ENVMAP_TYPE_PMREM
			vec3 worldNormal = transformNormalByInverseViewMatrix( normal, viewMatrix );
			vec4 envMapColor = textureLod( envMap, envMapRotation * worldNormal, ENVMAP_MAX_LOD );
			return PI * envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	vec3 getIBLRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
		#ifdef ENVMAP_TYPE_PMREM
			vec3 reflectVec = reflect( - viewDir, normal );
			reflectVec = normalize( mix( reflectVec, normal, pow4( roughness ) ) );
			reflectVec = transformDirectionByInverseViewMatrix( reflectVec, viewMatrix );
			vec4 envMapColor = textureLod( envMap, envMapRotation * reflectVec, roughnessToMip( roughness ) );
			return envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	#ifdef USE_RETROREFLECTION
		vec3 getIBLRetroRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
			#ifdef ENVMAP_TYPE_PMREM
				vec3 retroVec = normalize( mix( viewDir, normal, pow4( roughness ) ) );
				retroVec = transformDirectionByInverseViewMatrix( retroVec, viewMatrix );
				vec4 envMapColor = textureLod( envMap, envMapRotation * retroVec, roughnessToMip( roughness ) );
				return envMapColor.rgb * envMapIntensity;
			#else
				return vec3( 0.0 );
			#endif
		}
	#endif
	#ifdef USE_ANISOTROPY
		vec3 getIBLAnisotropyRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
			#ifdef ENVMAP_TYPE_PMREM
				vec3 bentNormal = cross( bitangent, viewDir );
				bentNormal = normalize( cross( bentNormal, bitangent ) );
				bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
				return getIBLRadiance( viewDir, bentNormal, roughness );
			#else
				return vec3( 0.0 );
			#endif
		}
		#ifdef USE_RETROREFLECTION
			vec3 getIBLAnisotropyRetroRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
				#ifdef ENVMAP_TYPE_PMREM
					vec3 bentNormal = cross( bitangent, viewDir );
					bentNormal = normalize( cross( bentNormal, bitangent ) );
					bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
					return getIBLRetroRadiance( viewDir, bentNormal, roughness );
				#else
					return vec3( 0.0 );
				#endif
			}
		#endif
	#endif
#endif`,jg=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,t0=`varying vec3 vViewPosition;
struct ToonMaterial {
	vec3 diffuseColor;
};
void RE_Direct_Toon( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 irradiance = getGradientIrradiance( geometryNormal, directLight.direction ) * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Toon( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Toon
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,e0=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,n0=`varying vec3 vViewPosition;
struct BlinnPhongMaterial {
	vec3 diffuseColor;
	vec3 specularColor;
	float specularShininess;
	float specularStrength;
};
void RE_Direct_BlinnPhong( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
	reflectedLight.directSpecular += irradiance * BRDF_BlinnPhong( directLight.direction, geometryViewDir, geometryNormal, material.specularColor, material.specularShininess ) * material.specularStrength;
}
void RE_IndirectDiffuse_BlinnPhong( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_BlinnPhong
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,i0=`PhysicalMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.diffuseContribution = diffuseColor.rgb * ( 1.0 - metalnessFactor );
material.metalness = metalnessFactor;
vec3 dxy = max( abs( dFdx( nonPerturbedNormal ) ), abs( dFdy( nonPerturbedNormal ) ) );
float geometryRoughness = max( max( dxy.x, dxy.y ), dxy.z );
material.roughness = max( roughnessFactor, 0.045 );
material.roughness += geometryRoughness;
material.roughness = min( material.roughness, 1.0 );
#ifdef USE_DIFFUSE_ROUGHNESS
	float diffuseRoughnessFactor = diffuseRoughness;
	#ifdef USE_DIFFUSE_ROUGHNESSMAP
		diffuseRoughnessFactor *= texture2D( diffuseRoughnessMap, vDiffuseRoughnessMapUv ).r;
	#endif
	material.diffuseRoughness = saturate( diffuseRoughnessFactor );
#endif
#ifdef IOR
	material.ior = ior;
	#ifdef USE_SPECULAR
		float specularIntensityFactor = specularIntensity;
		vec3 specularColorFactor = specularColor;
		#ifdef USE_SPECULAR_COLORMAP
			specularColorFactor *= texture2D( specularColorMap, vSpecularColorMapUv ).rgb;
		#endif
		#ifdef USE_SPECULAR_INTENSITYMAP
			specularIntensityFactor *= texture2D( specularIntensityMap, vSpecularIntensityMapUv ).a;
		#endif
		material.specularF90 = mix( specularIntensityFactor, 1.0, metalnessFactor );
	#else
		float specularIntensityFactor = 1.0;
		vec3 specularColorFactor = vec3( 1.0 );
		material.specularF90 = 1.0;
	#endif
	material.specularColor = min( pow2( ( material.ior - 1.0 ) / ( material.ior + 1.0 ) ) * specularColorFactor, vec3( 1.0 ) ) * specularIntensityFactor;
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
#else
	material.specularColor = vec3( 0.04 );
	material.specularColorBlended = mix( material.specularColor, diffuseColor.rgb, metalnessFactor );
	material.specularF90 = 1.0;
#endif
#ifdef USE_CLEARCOAT
	material.clearcoat = clearcoat;
	material.clearcoatRoughness = clearcoatRoughness;
	material.clearcoatF0 = vec3( 0.04 );
	material.clearcoatF90 = 1.0;
	#ifdef USE_CLEARCOATMAP
		material.clearcoat *= texture2D( clearcoatMap, vClearcoatMapUv ).x;
	#endif
	#ifdef USE_CLEARCOAT_ROUGHNESSMAP
		material.clearcoatRoughness *= texture2D( clearcoatRoughnessMap, vClearcoatRoughnessMapUv ).y;
	#endif
	material.clearcoat = saturate( material.clearcoat );	material.clearcoatRoughness = max( material.clearcoatRoughness, 0.045 );
	material.clearcoatRoughness += geometryRoughness;
	material.clearcoatRoughness = min( material.clearcoatRoughness, 1.0 );
#endif
#ifdef USE_DISPERSION
	material.dispersion = dispersion;
#endif
#ifdef USE_RETROREFLECTION
	material.retroreflectivity = retroreflectivity;
#endif
#ifdef USE_IRIDESCENCE
	material.iridescence = iridescence;
	material.iridescenceIOR = iridescenceIOR;
	#ifdef USE_IRIDESCENCEMAP
		material.iridescence *= texture2D( iridescenceMap, vIridescenceMapUv ).r;
	#endif
	#ifdef USE_IRIDESCENCE_THICKNESSMAP
		material.iridescenceThickness = (iridescenceThicknessMaximum - iridescenceThicknessMinimum) * texture2D( iridescenceThicknessMap, vIridescenceThicknessMapUv ).g + iridescenceThicknessMinimum;
	#else
		material.iridescenceThickness = iridescenceThicknessMaximum;
	#endif
#endif
#ifdef USE_SHEEN
	material.sheenColor = sheenColor;
	#ifdef USE_SHEEN_COLORMAP
		material.sheenColor *= texture2D( sheenColorMap, vSheenColorMapUv ).rgb;
	#endif
	material.sheenRoughness = clamp( sheenRoughness, 0.0001, 1.0 );
	#ifdef USE_SHEEN_ROUGHNESSMAP
		material.sheenRoughness *= texture2D( sheenRoughnessMap, vSheenRoughnessMapUv ).a;
	#endif
#endif
#ifdef USE_ANISOTROPY
	#ifdef USE_ANISOTROPYMAP
		mat2 anisotropyMat = mat2( anisotropyVector.x, anisotropyVector.y, - anisotropyVector.y, anisotropyVector.x );
		vec3 anisotropyPolar = texture2D( anisotropyMap, vAnisotropyMapUv ).rgb;
		vec2 anisotropyV = anisotropyMat * normalize( 2.0 * anisotropyPolar.rg - vec2( 1.0 ) ) * anisotropyPolar.b;
	#else
		vec2 anisotropyV = anisotropyVector;
	#endif
	material.anisotropy = length( anisotropyV );
	if( material.anisotropy == 0.0 ) {
		anisotropyV = vec2( 1.0, 0.0 );
	} else {
		anisotropyV /= material.anisotropy;
		material.anisotropy = saturate( material.anisotropy );
	}
	material.alphaT = mix( pow2( material.roughness ), 1.0, pow2( material.anisotropy ) );
	material.anisotropyT = tbn[ 0 ] * anisotropyV.x + tbn[ 1 ] * anisotropyV.y;
	material.anisotropyB = tbn[ 1 ] * anisotropyV.x - tbn[ 0 ] * anisotropyV.y;
#endif`,s0=`uniform sampler2D dfgLUT;
struct PhysicalMaterial {
	vec3 diffuseColor;
	vec3 diffuseContribution;
	vec3 specularColor;
	vec3 specularColorBlended;
	float roughness;
	float metalness;
	float specularF90;
	float dispersion;
	vec2 dfg;
	vec3 multiScatteringCompensation;
	#ifdef USE_DIFFUSE_ROUGHNESS
		float diffuseRoughness;
	#endif
	#ifdef USE_RETROREFLECTION
		float retroreflectivity;
	#endif
	#ifdef USE_CLEARCOAT
		float clearcoat;
		float clearcoatRoughness;
		vec3 clearcoatF0;
		float clearcoatF90;
	#endif
	#ifdef USE_IRIDESCENCE
		float iridescence;
		float iridescenceIOR;
		float iridescenceThickness;
		vec3 iridescenceFresnel;
		vec3 iridescenceF0Dielectric;
		vec3 iridescenceF0Metallic;
	#endif
	#ifdef USE_SHEEN
		vec3 sheenColor;
		float sheenRoughness;
	#endif
	#ifdef IOR
		float ior;
	#endif
	#ifdef USE_TRANSMISSION
		float transmission;
		float transmissionAlpha;
		float thickness;
		float attenuationDistance;
		vec3 attenuationColor;
	#endif
	#ifdef USE_ANISOTROPY
		float anisotropy;
		float alphaT;
		vec3 anisotropyT;
		vec3 anisotropyB;
	#endif
};
vec3 clearcoatSpecularDirect = vec3( 0.0 );
vec3 clearcoatSpecularIndirect = vec3( 0.0 );
vec3 sheenSpecularDirect = vec3( 0.0 );
vec3 sheenSpecularIndirect = vec3(0.0 );
vec3 Schlick_to_F0( const in vec3 f, const in float f90, const in float dotVH ) {
    float x = clamp( 1.0 - dotVH, 0.0, 1.0 );
    float x2 = x * x;
    float x5 = clamp( x * x2 * x2, 0.0, 0.9999 );
    return ( f - vec3( f90 ) * x5 ) / ( 1.0 - x5 );
}
#ifdef USE_DIFFUSE_ROUGHNESS
	const float EON_EPSILON = 1e-7;
	float FON_DirectionalAlbedo( const in float mu, const in float roughness, const in float A ) {
		float muComp = 1.0 - mu;
		float gOverPi = muComp * ( 0.0571085289 + muComp * ( 0.491881867 + muComp * ( - 0.332181442 + muComp * 0.0714429953 ) ) );
		return A * ( 1.0 + roughness * gOverPi );
	}
	vec3 BRDF_EON( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 diffuseColor, const in float roughness ) {
		vec3 rho = saturate( diffuseColor );
		if ( roughness <= EON_EPSILON ) return BRDF_Lambert( rho );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float s = dot( lightDir, viewDir ) - dotNL * dotNV;
		float sOverT = ( s > 0.0 ) ? s / max( max( dotNL, dotNV ), EON_EPSILON ) : s;
		float A = 1.0 / ( 1.0 + ( 0.5 - 2.0 / ( 3.0 * PI ) ) * roughness );
		vec3 singleScatter = rho * RECIPROCAL_PI * A * ( 1.0 + roughness * sOverT );
		float averageAlbedo = A * ( 1.0 + ( 2.0 / 3.0 - 28.0 / ( 15.0 * PI ) ) * roughness );
		float albedoV = FON_DirectionalAlbedo( dotNV, roughness, A );
		float albedoL = FON_DirectionalAlbedo( dotNL, roughness, A );
		vec3 rhoMultiScatter = rho * rho * averageAlbedo / max( vec3( EON_EPSILON ), vec3( 1.0 ) - rho * ( 1.0 - averageAlbedo ) );
		vec3 multiScatter = rhoMultiScatter * RECIPROCAL_PI
			* max( EON_EPSILON, 1.0 - albedoV )
			* max( EON_EPSILON, 1.0 - albedoL )
			/ max( EON_EPSILON, 1.0 - averageAlbedo );
		return singleScatter + multiScatter;
	}
	vec3 EON_DirectionalAlbedo( const in vec3 diffuseColor, const in float roughness, const in float dotNV ) {
		vec3 rho = saturate( diffuseColor );
		if ( roughness <= EON_EPSILON ) return rho;
		float A = 1.0 / ( 1.0 + ( 0.5 - 2.0 / ( 3.0 * PI ) ) * roughness );
		float directionalAlbedo = FON_DirectionalAlbedo( dotNV, roughness, A );
		float averageAlbedo = A * ( 1.0 + ( 2.0 / 3.0 - 28.0 / ( 15.0 * PI ) ) * roughness );
		vec3 rhoMultiScatter = rho * rho * averageAlbedo / max( vec3( EON_EPSILON ), vec3( 1.0 ) - rho * ( 1.0 - averageAlbedo ) );
		return rho * directionalAlbedo + rhoMultiScatter * ( 1.0 - directionalAlbedo );
	}
#endif
float V_GGX_SmithCorrelated( const in float alpha, const in float dotNL, const in float dotNV ) {
	float a2 = pow2( alpha );
	float gv = dotNL * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNV ) );
	float gl = dotNV * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNL ) );
	return 0.5 / max( gv + gl, EPSILON );
}
float D_GGX( const in float alpha, const in float dotNH ) {
	float a2 = pow2( alpha );
	float denom = pow2( dotNH ) * ( a2 - 1.0 ) + 1.0;
	return RECIPROCAL_PI * a2 / pow2( denom );
}
#ifdef USE_ANISOTROPY
	float V_GGX_SmithCorrelated_Anisotropic( const in float alphaT, const in float alphaB, const in float dotTV, const in float dotBV, const in float dotTL, const in float dotBL, const in float dotNV, const in float dotNL ) {
		float gv = dotNL * length( vec3( alphaT * dotTV, alphaB * dotBV, dotNV ) );
		float gl = dotNV * length( vec3( alphaT * dotTL, alphaB * dotBL, dotNL ) );
		return 0.5 / max( gv + gl, EPSILON );
	}
	float D_GGX_Anisotropic( const in float alphaT, const in float alphaB, const in float dotNH, const in float dotTH, const in float dotBH ) {
		float a2 = alphaT * alphaB;
		highp vec3 v = vec3( alphaB * dotTH, alphaT * dotBH, a2 * dotNH );
		highp float v2 = dot( v, v );
		float w2 = a2 / v2;
		return RECIPROCAL_PI * a2 * pow2 ( w2 );
	}
#endif
#ifdef USE_CLEARCOAT
	vec3 BRDF_GGX_Clearcoat( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material) {
		vec3 f0 = material.clearcoatF0;
		float f90 = material.clearcoatF90;
		float roughness = max( material.clearcoatRoughness, 0.045 );
		float alpha = pow2( roughness );
		vec3 halfDir = normalize( lightDir + viewDir );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float dotNH = saturate( dot( normal, halfDir ) );
		float dotVH = saturate( dot( viewDir, halfDir ) );
		vec3 F = F_Schlick( f0, f90, dotVH );
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
		return F * ( V * D );
	}
#endif
vec3 BRDF_GGX( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 f0 = material.specularColorBlended;
	float f90 = material.specularF90;
	float roughness = max( material.roughness, 0.045 );
	float alpha = pow2( roughness );
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( f0, f90, dotVH );
	#ifdef USE_IRIDESCENCE
		F = mix( F, material.iridescenceFresnel, material.iridescence );
	#endif
	#ifdef USE_ANISOTROPY
		float dotTL = dot( material.anisotropyT, lightDir );
		float dotTV = dot( material.anisotropyT, viewDir );
		float dotTH = dot( material.anisotropyT, halfDir );
		float dotBL = dot( material.anisotropyB, lightDir );
		float dotBV = dot( material.anisotropyB, viewDir );
		float dotBH = dot( material.anisotropyB, halfDir );
		float alphaT = max( material.alphaT, alpha );
		float V = V_GGX_SmithCorrelated_Anisotropic( alphaT, alpha, dotTV, dotBV, dotTL, dotBL, dotNV, dotNL );
		float D = D_GGX_Anisotropic( alphaT, alpha, dotNH, dotTH, dotBH );
	#else
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
	#endif
	return F * ( V * D );
}
vec2 LTC_Uv( const in vec3 N, const in vec3 V, const in float roughness ) {
	const float LUT_SIZE = 64.0;
	const float LUT_SCALE = ( LUT_SIZE - 1.0 ) / LUT_SIZE;
	const float LUT_BIAS = 0.5 / LUT_SIZE;
	float dotNV = saturate( dot( N, V ) );
	vec2 uv = vec2( roughness, sqrt( 1.0 - dotNV ) );
	uv = uv * LUT_SCALE + LUT_BIAS;
	return uv;
}
float LTC_ClippedSphereFormFactor( const in vec3 f ) {
	float l = length( f );
	return max( ( l * l + f.z ) / ( l + 1.0 ), 0.0 );
}
vec3 LTC_EdgeVectorFormFactor( const in vec3 v1, const in vec3 v2 ) {
	float x = dot( v1, v2 );
	float y = abs( x );
	float a = 0.8543985 + ( 0.4965155 + 0.0145206 * y ) * y;
	float b = 3.4175940 + ( 4.1616724 + y ) * y;
	float v = a / b;
	float theta_sintheta = ( x > 0.0 ) ? v : 0.5 * inversesqrt( max( 1.0 - x * x, 1e-7 ) ) - v;
	return cross( v1, v2 ) * theta_sintheta;
}
vec3 LTC_Evaluate( const in vec3 N, const in vec3 V, const in vec3 P, const in mat3 mInv, const in vec3 rectCoords[ 4 ] ) {
	vec3 v1 = rectCoords[ 1 ] - rectCoords[ 0 ];
	vec3 v2 = rectCoords[ 3 ] - rectCoords[ 0 ];
	vec3 lightNormal = cross( v1, v2 );
	if( dot( lightNormal, P - rectCoords[ 0 ] ) < 0.0 ) return vec3( 0.0 );
	vec3 T1, T2;
	T1 = normalize( V - N * dot( V, N ) );
	T2 = - cross( N, T1 );
	mat3 mat = mInv * transpose( mat3( T1, T2, N ) );
	vec3 coords[ 4 ];
	coords[ 0 ] = mat * ( rectCoords[ 0 ] - P );
	coords[ 1 ] = mat * ( rectCoords[ 1 ] - P );
	coords[ 2 ] = mat * ( rectCoords[ 2 ] - P );
	coords[ 3 ] = mat * ( rectCoords[ 3 ] - P );
	coords[ 0 ] = normalize( coords[ 0 ] );
	coords[ 1 ] = normalize( coords[ 1 ] );
	coords[ 2 ] = normalize( coords[ 2 ] );
	coords[ 3 ] = normalize( coords[ 3 ] );
	vec3 vectorFormFactor = vec3( 0.0 );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 0 ], coords[ 1 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 1 ], coords[ 2 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 2 ], coords[ 3 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 3 ], coords[ 0 ] );
	float result = LTC_ClippedSphereFormFactor( vectorFormFactor );
	return vec3( result );
}
#if defined( USE_SHEEN )
float D_Charlie( float roughness, float dotNH ) {
	float alpha = pow2( roughness );
	float invAlpha = 1.0 / alpha;
	float cos2h = dotNH * dotNH;
	float sin2h = max( 1.0 - cos2h, 0.0078125 );
	return ( 2.0 + invAlpha ) * pow( sin2h, invAlpha * 0.5 ) / ( 2.0 * PI );
}
float V_Neubelt( float dotNV, float dotNL ) {
	return saturate( 1.0 / ( 4.0 * ( dotNL + dotNV - dotNL * dotNV ) ) );
}
vec3 BRDF_Sheen( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, vec3 sheenColor, const in float sheenRoughness ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float D = D_Charlie( sheenRoughness, dotNH );
	float V = V_Neubelt( dotNV, dotNL );
	return sheenColor * ( D * V );
}
#endif
float IBLSheenBRDF( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	float r2 = roughness * roughness;
	float rInv = 1.0 / ( roughness + 0.1 );
	float a = -1.9362 + 1.0678 * roughness + 0.4573 * r2 - 0.8469 * rInv;
	float b = -0.6014 + 0.5538 * roughness - 0.4670 * r2 - 0.1255 * rInv;
	float DG = exp( a * dotNV + b );
	return saturate( DG );
}
vec3 EnvironmentBRDF( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	vec2 fab = texture2D( dfgLUT, vec2( roughness, dotNV ) ).rg;
	return specularColor * fab.x + specularF90 * fab.y;
}
#ifdef USE_IRIDESCENCE
void computeMultiscatteringIridescence( const in vec2 fab, const in vec3 specularColor, const in float specularF90, const in float iridescence, const in vec3 iridescenceF0, inout vec3 singleScatter, inout vec3 multiScatter ) {
#else
void computeMultiscattering( const in vec2 fab, const in vec3 specularColor, const in float specularF90, inout vec3 singleScatter, inout vec3 multiScatter ) {
#endif
	#ifdef USE_IRIDESCENCE
		vec3 Fr = mix( specularColor, iridescenceF0, iridescence );
	#else
		vec3 Fr = specularColor;
	#endif
	vec3 FssEss = Fr * fab.x + specularF90 * fab.y;
	float Ess = fab.x + fab.y;
	float Ems = 1.0 - Ess;
	vec3 Favg = Fr + ( 1.0 - Fr ) * 0.047619;	vec3 Fms = FssEss * Favg / ( 1.0 - Ems * Favg );
	singleScatter += FssEss;
	multiScatter += Fms * Ems;
}
#if NUM_RECT_AREA_LIGHTS > 0
	void RE_Direct_RectArea_Physical( const in RectAreaLight rectAreaLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
		vec3 normal = geometryNormal;
		vec3 viewDir = geometryViewDir;
		vec3 position = geometryPosition;
		vec3 lightPos = rectAreaLight.position;
		vec3 halfWidth = rectAreaLight.halfWidth;
		vec3 halfHeight = rectAreaLight.halfHeight;
		vec3 lightColor = rectAreaLight.color;
		float roughness = material.roughness;
		vec3 rectCoords[ 4 ];
		rectCoords[ 0 ] = lightPos + halfWidth - halfHeight;		rectCoords[ 1 ] = lightPos - halfWidth - halfHeight;
		rectCoords[ 2 ] = lightPos - halfWidth + halfHeight;
		rectCoords[ 3 ] = lightPos + halfWidth + halfHeight;
		vec2 uv = LTC_Uv( normal, viewDir, roughness );
		vec4 t1 = texture2D( ltc_1, uv );
		vec4 t2 = texture2D( ltc_2, uv );
		mat3 mInv = mat3(
			vec3( t1.x, 0, t1.y ),
			vec3(    0, 1,    0 ),
			vec3( t1.z, 0, t1.w )
		);
		vec3 fresnel = ( material.specularColorBlended * t2.x + ( material.specularF90 - material.specularColorBlended ) * t2.y );
		reflectedLight.directSpecular += lightColor * fresnel * LTC_Evaluate( normal, viewDir, position, mInv, rectCoords );
		reflectedLight.directDiffuse += lightColor * material.diffuseContribution * LTC_Evaluate( normal, viewDir, position, mat3( 1.0 ), rectCoords );
		#ifdef USE_CLEARCOAT
			vec3 Ncc = geometryClearcoatNormal;
			vec2 uvClearcoat = LTC_Uv( Ncc, viewDir, material.clearcoatRoughness );
			vec4 t1Clearcoat = texture2D( ltc_1, uvClearcoat );
			vec4 t2Clearcoat = texture2D( ltc_2, uvClearcoat );
			mat3 mInvClearcoat = mat3(
				vec3( t1Clearcoat.x, 0, t1Clearcoat.y ),
				vec3(             0, 1,             0 ),
				vec3( t1Clearcoat.z, 0, t1Clearcoat.w )
			);
			vec3 fresnelClearcoat = material.clearcoatF0 * t2Clearcoat.x + ( material.clearcoatF90 - material.clearcoatF0 ) * t2Clearcoat.y;
			clearcoatSpecularDirect += lightColor * fresnelClearcoat * LTC_Evaluate( Ncc, viewDir, position, mInvClearcoat, rectCoords );
		#endif
	}
#endif
void RE_Direct_Physical( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	#ifdef USE_CLEARCOAT
		float dotNLcc = saturate( dot( geometryClearcoatNormal, directLight.direction ) );
		vec3 ccIrradiance = dotNLcc * directLight.color;
		clearcoatSpecularDirect += ccIrradiance * BRDF_GGX_Clearcoat( directLight.direction, geometryViewDir, geometryClearcoatNormal, material );
	#endif
	#ifdef USE_SHEEN
 
 		sheenSpecularDirect += irradiance * BRDF_Sheen( directLight.direction, geometryViewDir, geometryNormal, material.sheenColor, material.sheenRoughness );
 
 		float sheenAlbedoV = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
 		float sheenAlbedoL = IBLSheenBRDF( geometryNormal, directLight.direction, material.sheenRoughness );
 
 		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * max( sheenAlbedoV, sheenAlbedoL );
 
 		irradiance *= sheenEnergyComp;
 
 	#endif
	vec3 specularBRDF = BRDF_GGX( directLight.direction, geometryViewDir, geometryNormal, material );
	#ifdef USE_RETROREFLECTION
		vec3 retroViewDir = reflect( - geometryViewDir, geometryNormal );
		vec3 retroSpecularBRDF = BRDF_GGX( directLight.direction, retroViewDir, geometryNormal, material );
		specularBRDF = mix( specularBRDF, retroSpecularBRDF, saturate( material.retroreflectivity ) );
	#endif
	reflectedLight.directSpecular += irradiance * specularBRDF * material.multiScatteringCompensation;
	vec3 halfDir = normalize( directLight.direction + geometryViewDir );
	float dotVH = saturate( dot( geometryViewDir, halfDir ) );
	vec3 F = F_Schlick( material.specularColor, material.specularF90, dotVH );
	#ifdef USE_RETROREFLECTION
		vec3 retroHalfDir = normalize( directLight.direction + retroViewDir );
		float dotRetroVH = saturate( dot( retroViewDir, retroHalfDir ) );
		vec3 retroF = F_Schlick( material.specularColor, material.specularF90, dotRetroVH );
		F = mix( F, retroF, saturate( material.retroreflectivity ) );
	#endif
	#ifdef USE_DIFFUSE_ROUGHNESS
		vec3 diffuseBRDF = BRDF_EON( directLight.direction, geometryViewDir, geometryNormal, material.diffuseColor, material.diffuseRoughness ) * ( 1.0 - material.metalness );
	#else
		vec3 diffuseBRDF = BRDF_Lambert( material.diffuseContribution );
	#endif
	reflectedLight.directDiffuse += irradiance * diffuseBRDF * ( 1.0 - F );
}
void RE_IndirectDiffuse_Physical( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 singleScattering = vec3( 0.0 );
	vec3 multiScattering = vec3( 0.0 );
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( material.dfg, material.specularColor, material.specularF90, material.iridescence, material.iridescenceF0Dielectric, singleScattering, multiScattering );
	#else
		computeMultiscattering( material.dfg, material.specularColor, material.specularF90, singleScattering, multiScattering );
	#endif
	#ifdef USE_DIFFUSE_ROUGHNESS
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		vec3 diffuseAlbedo = EON_DirectionalAlbedo( material.diffuseColor, material.diffuseRoughness, dotNV ) * ( 1.0 - material.metalness );
		vec3 diffuse = irradiance * RECIPROCAL_PI * diffuseAlbedo * ( 1.0 - singleScattering - multiScattering );
	#else
		vec3 diffuse = irradiance * BRDF_Lambert( material.diffuseContribution ) * ( 1.0 - singleScattering - multiScattering );
	#endif
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		sheenSpecularIndirect += irradiance * material.sheenColor * sheenAlbedo * RECIPROCAL_PI;
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		diffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectDiffuse += diffuse;
}
void RE_IndirectSpecular_Physical( const in vec3 radiance, const in vec3 irradiance, const in vec3 clearcoatRadiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight) {
	#ifdef USE_CLEARCOAT
		clearcoatSpecularIndirect += clearcoatRadiance * EnvironmentBRDF( geometryClearcoatNormal, geometryViewDir, material.clearcoatF0, material.clearcoatF90, material.clearcoatRoughness );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularIndirect += irradiance * material.sheenColor * IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness ) * RECIPROCAL_PI;
 	#endif
	vec3 singleScatteringDielectric = vec3( 0.0 );
	vec3 multiScatteringDielectric = vec3( 0.0 );
	vec3 singleScatteringMetallic = vec3( 0.0 );
	vec3 multiScatteringMetallic = vec3( 0.0 );
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( material.dfg, material.specularColor, material.specularF90, material.iridescence, material.iridescenceF0Dielectric, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscatteringIridescence( material.dfg, material.diffuseColor, material.specularF90, material.iridescence, material.iridescenceF0Metallic, singleScatteringMetallic, multiScatteringMetallic );
	#else
		computeMultiscattering( material.dfg, material.specularColor, material.specularF90, singleScatteringDielectric, multiScatteringDielectric );
		computeMultiscattering( material.dfg, material.diffuseColor, material.specularF90, singleScatteringMetallic, multiScatteringMetallic );
	#endif
	vec3 singleScattering = mix( singleScatteringDielectric, singleScatteringMetallic, material.metalness );
	vec3 multiScattering = mix( multiScatteringDielectric, multiScatteringMetallic, material.metalness );
	vec3 totalScatteringDielectric = singleScatteringDielectric + multiScatteringDielectric;
	#ifdef USE_DIFFUSE_ROUGHNESS
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		vec3 diffuse = EON_DirectionalAlbedo( material.diffuseColor, material.diffuseRoughness, dotNV ) * ( 1.0 - material.metalness ) * ( 1.0 - totalScatteringDielectric );
	#else
		vec3 diffuse = material.diffuseContribution * ( 1.0 - totalScatteringDielectric );
	#endif
	vec3 cosineWeightedIrradiance = irradiance * RECIPROCAL_PI;
	vec3 indirectSpecular = radiance * singleScattering;
	indirectSpecular += multiScattering * cosineWeightedIrradiance;
	vec3 indirectDiffuse = diffuse * cosineWeightedIrradiance;
	#ifdef USE_SHEEN
		float sheenAlbedo = IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
		float sheenEnergyComp = 1.0 - max3( material.sheenColor ) * sheenAlbedo;
		indirectSpecular *= sheenEnergyComp;
		indirectDiffuse *= sheenEnergyComp;
	#endif
	reflectedLight.indirectSpecular += indirectSpecular;
	reflectedLight.indirectDiffuse += indirectDiffuse;
}
#define RE_Direct				RE_Direct_Physical
#define RE_Direct_RectArea		RE_Direct_RectArea_Physical
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Physical
#define RE_IndirectSpecular		RE_IndirectSpecular_Physical
float computeSpecularOcclusion( const in float dotNV, const in float ambientOcclusion, const in float roughness ) {
	return saturate( pow( dotNV + ambientOcclusion, exp2( - 16.0 * roughness - 1.0 ) ) - 1.0 + ambientOcclusion );
}`,r0=`
vec3 geometryPosition = - vViewPosition;
vec3 geometryNormal = normal;
vec3 geometryViewDir = ( isOrthographic ) ? vec3( 0, 0, 1 ) : normalize( vViewPosition );
vec3 geometryClearcoatNormal = vec3( 0.0 );
#ifdef USE_CLEARCOAT
	geometryClearcoatNormal = clearcoatNormal;
#endif
#ifdef USE_IRIDESCENCE
	float dotNVi = saturate( dot( normal, geometryViewDir ) );
	if ( material.iridescenceThickness == 0.0 ) {
		material.iridescence = 0.0;
	} else {
		material.iridescence = saturate( material.iridescence );
	}
	if ( material.iridescence > 0.0 ) {
		vec3 iridescenceFresnelDielectric = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.specularColor );
		vec3 iridescenceFresnelMetallic = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.diffuseColor );
		material.iridescenceFresnel = mix( iridescenceFresnelDielectric, iridescenceFresnelMetallic, material.metalness );
		material.iridescenceF0Dielectric = Schlick_to_F0( iridescenceFresnelDielectric, 1.0, dotNVi );
		material.iridescenceF0Metallic = Schlick_to_F0( iridescenceFresnelMetallic, 1.0, dotNVi );
	}
#endif
#ifdef STANDARD
	float dotNVms = saturate( dot( geometryNormal, geometryViewDir ) );
	material.dfg = texture2D( dfgLUT, vec2( material.roughness, dotNVms ) ).rg;
	#if ( NUM_SUN_LIGHTS > 0 || NUM_DIR_LIGHTS > 0 || NUM_POINT_LIGHTS > 0 || NUM_SPOT_LIGHTS > 0 )
		float EssMs = material.dfg.x + material.dfg.y;
		material.multiScatteringCompensation = 1.0 + material.specularColorBlended * ( 1.0 / EssMs - 1.0 );
	#endif
#endif
IncidentLight directLight;
#if ( NUM_POINT_LIGHTS > 0 ) && defined( RE_Direct )
	PointLight pointLight;
	#if defined( USE_SHADOWMAP ) && NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHTS; i ++ ) {
		pointLight = pointLights[ i ];
		getPointLightInfo( pointLight, geometryPosition, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_POINT_LIGHT_SHADOWS ) && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
		pointLightShadow = pointLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getPointShadow( pointShadowMap[ i ], pointLightShadow.shadowMapSize, pointLightShadow.shadowIntensity, pointLightShadow.shadowBias, pointLightShadow.shadowRadius, vPointShadowCoord[ i ], pointLightShadow.shadowCameraNear, pointLightShadow.shadowCameraFar ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SPOT_LIGHTS > 0 ) && defined( RE_Direct )
	SpotLight spotLight;
	vec4 spotColor;
	vec3 spotLightCoord;
	bool inSpotLightMap;
	#if defined( USE_SHADOWMAP ) && NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHTS; i ++ ) {
		spotLight = spotLights[ i ];
		getSpotLightInfo( spotLight, geometryPosition, directLight );
		#if ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#define SPOT_LIGHT_MAP_INDEX UNROLLED_LOOP_INDEX
		#elif ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		#define SPOT_LIGHT_MAP_INDEX NUM_SPOT_LIGHT_MAPS
		#else
		#define SPOT_LIGHT_MAP_INDEX ( UNROLLED_LOOP_INDEX - NUM_SPOT_LIGHT_SHADOWS + NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#endif
		#if ( SPOT_LIGHT_MAP_INDEX < NUM_SPOT_LIGHT_MAPS )
			spotLightCoord = vSpotLightCoord[ i ].xyz / vSpotLightCoord[ i ].w;
			inSpotLightMap = all( lessThan( abs( spotLightCoord * 2. - 1. ), vec3( 1.0 ) ) );
			spotColor = texture2D( spotLightMap[ SPOT_LIGHT_MAP_INDEX ], spotLightCoord.xy );
			directLight.color = inSpotLightMap ? directLight.color * spotColor.rgb : directLight.color;
		#endif
		#undef SPOT_LIGHT_MAP_INDEX
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		spotLightShadow = spotLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( spotShadowMap[ i ], spotLightShadow.shadowMapSize, spotLightShadow.shadowIntensity, spotLightShadow.shadowBias, spotLightShadow.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SUN_LIGHTS > 0 ) && defined( RE_Direct )
	SunLight sunLight;
	#if defined( USE_SHADOWMAP ) && NUM_SUN_LIGHT_SHADOWS > 0
	SunLightShadow sunLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SUN_LIGHTS; i ++ ) {
		sunLight = sunLights[ i ];
		getSunLightInfo( sunLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SUN_LIGHT_SHADOWS )
		sunLightShadow = sunLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getSunShadow( sunShadowMap[ i ], sunLightShadow, UNROLLED_LOOP_INDEX ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_DIR_LIGHTS > 0 ) && defined( RE_Direct )
	DirectionalLight directionalLight;
	#if defined( USE_SHADOWMAP ) && NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHTS; i ++ ) {
		directionalLight = directionalLights[ i ];
		getDirectionalLightInfo( directionalLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_DIR_LIGHT_SHADOWS )
		directionalLightShadow = directionalLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( directionalShadowMap[ i ], directionalLightShadow.shadowMapSize, directionalLightShadow.shadowIntensity, directionalLightShadow.shadowBias, directionalLightShadow.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_RECT_AREA_LIGHTS > 0 ) && defined( RE_Direct_RectArea )
	RectAreaLight rectAreaLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_RECT_AREA_LIGHTS; i ++ ) {
		rectAreaLight = rectAreaLights[ i ];
		RE_Direct_RectArea( rectAreaLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if defined( RE_IndirectDiffuse )
	vec3 iblIrradiance = vec3( 0.0 );
	vec3 irradiance = getAmbientLightIrradiance( ambientLightColor );
	#if defined( USE_LIGHT_PROBES )
		irradiance += getLightProbeIrradiance( lightProbe, geometryNormal );
	#endif
	#if ( NUM_HEMI_LIGHTS > 0 )
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_HEMI_LIGHTS; i ++ ) {
			irradiance += getHemisphereLightIrradiance( hemisphereLights[ i ], geometryNormal );
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_LIGHT_PROBE_GRIDS > 0
		vec3 probeWorldPos = ( ( vec4( geometryPosition, 1.0 ) - viewMatrix[ 3 ] ) * viewMatrix ).xyz;
		vec3 probeWorldNormal = transformNormalByInverseViewMatrix( geometryNormal, viewMatrix );
		int probeGrid = - 1;
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_LIGHT_PROBE_GRIDS; i ++ ) {
			if ( isInsideLightProbeGrid( probeWorldPos, probeWorldNormal, probesMin[ i ], probesMax[ i ], probesResolution[ i ] ) ) probeGrid = UNROLLED_LOOP_INDEX;
		}
		#pragma unroll_loop_end
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_LIGHT_PROBE_GRIDS; i ++ ) {
			if ( probeGrid == UNROLLED_LOOP_INDEX ) irradiance += getLightProbeGridIrradiance( probesSH[ i ], probesMin[ i ], probesMax[ i ], probesResolution[ i ], probeWorldPos, probeWorldNormal );
		}
		#pragma unroll_loop_end
	#endif
#endif
#if defined( RE_IndirectSpecular )
	vec3 radiance = vec3( 0.0 );
	vec3 clearcoatRadiance = vec3( 0.0 );
#endif`,o0=`#if defined( RE_IndirectDiffuse )
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
		irradiance += lightMapIrradiance;
	#endif
	#if defined( USE_ENVMAP ) && defined( ENVMAP_TYPE_PMREM )
		#if defined( STANDARD ) || defined( LAMBERT ) || defined( PHONG )
			iblIrradiance += getIBLIrradiance( geometryNormal );
		#endif
	#endif
#endif
#if defined( USE_ENVMAP ) && defined( RE_IndirectSpecular )
	#ifdef USE_ANISOTROPY
		vec3 iblRadiance = getIBLAnisotropyRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
	#else
		vec3 iblRadiance = getIBLRadiance( geometryViewDir, geometryNormal, material.roughness );
	#endif
	#ifdef USE_RETROREFLECTION
		#ifdef USE_ANISOTROPY
			vec3 retroIBLRadiance = getIBLAnisotropyRetroRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
		#else
			vec3 retroIBLRadiance = getIBLRetroRadiance( geometryViewDir, geometryNormal, material.roughness );
		#endif
		iblRadiance = mix( iblRadiance, retroIBLRadiance, saturate( material.retroreflectivity ) );
	#endif
	radiance += iblRadiance;
	#ifdef USE_CLEARCOAT
		clearcoatRadiance += getIBLRadiance( geometryViewDir, geometryClearcoatNormal, material.clearcoatRoughness );
	#endif
#endif`,a0=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,l0=`#if NUM_LIGHT_PROBE_GRIDS > 0
uniform highp sampler3D probesSH[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesMin[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesMax[ NUM_LIGHT_PROBE_GRIDS ];
uniform vec3 probesResolution[ NUM_LIGHT_PROBE_GRIDS ];
bool isInsideLightProbeGrid( vec3 worldPos, vec3 worldNormal, vec3 probesMin, vec3 probesMax, vec3 probesResolution ) {
	vec3 spacing = ( probesMax - probesMin ) / probesResolution;
	vec3 samplePos = worldPos + worldNormal * spacing * 0.5;
	vec3 margin = spacing * 0.01;
	return all( greaterThanEqual( samplePos, probesMin - margin ) ) && all( lessThanEqual( samplePos, probesMax + margin ) );
}
vec3 getLightProbeGridIrradiance( highp sampler3D probesSH, vec3 probesMin, vec3 probesMax, vec3 probesResolution, vec3 worldPos, vec3 worldNormal ) {
	vec3 res = probesResolution;
	vec3 gridRange = probesMax - probesMin;
	vec3 probeSpacing = gridRange / res;
	vec3 samplePos = worldPos + worldNormal * probeSpacing * 0.5;
	vec3 uvw = clamp( ( samplePos - probesMin ) / gridRange, 0.5 / res, 1.0 - 0.5 / res );
	float nz          = res.z;
	float paddedSlices = nz + 2.0;
	float atlasDepth  = 7.0 * paddedSlices;
	float uvZBase     = uvw.z * nz + 1.0;
	vec4 s0 = texture( probesSH, vec3( uvw.xy, ( uvZBase                       ) / atlasDepth ) );
	vec4 s1 = texture( probesSH, vec3( uvw.xy, ( uvZBase +       paddedSlices   ) / atlasDepth ) );
	vec4 s2 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 2.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s3 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 3.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s4 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 4.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s5 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 5.0 * paddedSlices   ) / atlasDepth ) );
	vec4 s6 = texture( probesSH, vec3( uvw.xy, ( uvZBase + 6.0 * paddedSlices   ) / atlasDepth ) );
	vec3 c0 = s0.xyz;
	vec3 c1 = vec3( s0.w, s1.xy );
	vec3 c2 = vec3( s1.zw, s2.x );
	vec3 c3 = s2.yzw;
	vec3 c4 = s3.xyz;
	vec3 c5 = vec3( s3.w, s4.xy );
	vec3 c6 = vec3( s4.zw, s5.x );
	vec3 c7 = s5.yzw;
	vec3 c8 = s6.xyz;
	float x = worldNormal.x, y = worldNormal.y, z = worldNormal.z;
	vec3 result = c0 * 0.886227;
	result += c1 * 2.0 * 0.511664 * y;
	result += c2 * 2.0 * 0.511664 * z;
	result += c3 * 2.0 * 0.511664 * x;
	result += c4 * 2.0 * 0.429043 * x * y;
	result += c5 * 2.0 * 0.429043 * y * z;
	result += c6 * ( 0.743125 * z * z - 0.247708 );
	result += c7 * 2.0 * 0.429043 * x * z;
	result += c8 * 0.429043 * ( x * x - y * y );
	return max( result, vec3( 0.0 ) );
}
#endif`,c0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,h0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,u0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,f0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,d0=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,p0=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,m0=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
	#if defined( USE_POINTS_UV )
		vec2 uv = vUv;
	#else
		vec2 uv = ( uvTransform * vec3( gl_PointCoord.x, 1.0 - gl_PointCoord.y, 1 ) ).xy;
	#endif
#endif
#ifdef USE_MAP
	diffuseColor *= texture2D( map, uv );
#endif
#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, uv ).g;
#endif`,g0=`#if defined( USE_POINTS_UV )
	varying vec2 vUv;
#else
	#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
		uniform mat3 uvTransform;
	#endif
#endif
#ifdef USE_MAP
	uniform sampler2D map;
#endif
#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,_0=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,x0=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,y0=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,v0=`#if defined( USE_MORPHCOLORS )
	#if defined( USE_COLOR_ALPHA )
		vColor *= morphTargetBaseInfluence;
	#elif defined( USE_COLOR )
		vColor.rgb *= morphTargetBaseInfluence;
	#endif
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		#if defined( USE_COLOR_ALPHA )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ) * morphTargetInfluences[ i ];
		#elif defined( USE_COLOR )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor.rgb += getMorph( gl_VertexID, i, 2 ).rgb * morphTargetInfluences[ i ];
		#endif
	}
#endif`,M0=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,S0=`#ifdef USE_MORPHTARGETS
	#ifndef USE_INSTANCING_MORPH
		uniform float morphTargetBaseInfluence;
		uniform float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	#endif
	uniform sampler2DArray morphTargetsTexture;
	uniform ivec2 morphTargetsTextureSize;
	vec4 getMorph( const in int vertexIndex, const in int morphTargetIndex, const in int offset ) {
		int texelIndex = vertexIndex * MORPHTARGETS_TEXTURE_STRIDE + offset;
		int y = texelIndex / morphTargetsTextureSize.x;
		int x = texelIndex - y * morphTargetsTextureSize.x;
		ivec3 morphUV = ivec3( x, y, morphTargetIndex );
		return texelFetch( morphTargetsTexture, morphUV, 0 );
	}
#endif`,b0=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,w0=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
#ifdef FLAT_SHADED
	vec3 fdx = dFdx( vViewPosition );
	vec3 fdy = dFdy( vViewPosition );
	vec3 normal = normalize( cross( fdx, fdy ) );
#else
	vec3 normal = normalize( vNormal );
	#ifdef DOUBLE_SIDED
		normal *= faceDirection;
	#endif
#endif
#if defined( USE_NORMALMAP_TANGENTSPACE ) || defined( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY )
	#ifdef USE_TANGENT
		mat3 tbn = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn = getTangentFrame( - vViewPosition, normal,
		#if defined( USE_NORMALMAP )
			vNormalMapUv
		#elif defined( USE_CLEARCOAT_NORMALMAP )
			vClearcoatNormalMapUv
		#else
			vUv
		#endif
		);
	#endif
	#ifdef DOUBLE_SIDED
		tbn[0] *= faceDirection;
		tbn[1] *= faceDirection;
	#endif
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	#ifdef USE_TANGENT
		mat3 tbn2 = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn2 = getTangentFrame( - vViewPosition, normal, vClearcoatNormalMapUv );
	#endif
	#ifdef DOUBLE_SIDED
		tbn2[0] *= faceDirection;
		tbn2[1] *= faceDirection;
	#endif
#endif
vec3 nonPerturbedNormal = normal;`,T0=`#ifdef USE_NORMALMAP_OBJECTSPACE
	normal = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#ifdef FLIP_SIDED
		normal = - normal;
	#endif
	#ifdef DOUBLE_SIDED
		normal = normal * faceDirection;
	#endif
	normal = normalize( normalMatrix * normal );
#elif defined( USE_NORMALMAP_TANGENTSPACE )
	vec3 mapN = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#if defined( USE_PACKED_NORMALMAP )
		mapN = vec3( mapN.xy, sqrt( saturate( 1.0 - dot( mapN.xy, mapN.xy ) ) ) );
	#endif
	mapN.xy *= normalScale;
	normal = normalize( tbn * mapN );
#elif defined( USE_BUMPMAP )
	normal = perturbNormalArb( - vViewPosition, normal, dHdxy_fwd(), faceDirection );
#endif`,E0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,A0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,R0=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
		#ifdef FLIP_SIDED
			vBitangent = - vBitangent;
		#endif
	#endif
#endif`,C0=`#ifdef USE_NORMALMAP
	uniform sampler2D normalMap;
	uniform vec2 normalScale;
#endif
#ifdef USE_NORMALMAP_OBJECTSPACE
	uniform mat3 normalMatrix;
#endif
#if ! defined ( USE_TANGENT ) && ( defined ( USE_NORMALMAP_TANGENTSPACE ) || defined ( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY ) )
	mat3 getTangentFrame( vec3 eye_pos, vec3 surf_norm, vec2 uv ) {
		vec3 q0 = dFdx( eye_pos.xyz );
		vec3 q1 = dFdy( eye_pos.xyz );
		vec2 st0 = dFdx( uv.st );
		vec2 st1 = dFdy( uv.st );
		vec3 N = surf_norm;
		vec3 q1perp = cross( q1, N );
		vec3 q0perp = cross( N, q0 );
		vec3 T = q1perp * st0.x + q0perp * st1.x;
		vec3 B = q1perp * st0.y + q0perp * st1.y;
		float det = max( dot( T, T ), dot( B, B ) );
		float scale = ( det == 0.0 ) ? 0.0 : inversesqrt( det );
		return mat3( T * scale, B * scale, N );
	}
#endif`,P0=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,I0=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,L0=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,D0=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,N0=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,U0=`vec3 packNormalToRGB( const in vec3 normal ) {
	return normalize( normal ) * 0.5 + 0.5;
}
vec3 unpackRGBToNormal( const in vec3 rgb ) {
	return 2.0 * rgb.xyz - 1.0;
}
const float PackUpscale = 256. / 255.;const float UnpackDownscale = 255. / 256.;const float ShiftRight8 = 1. / 256.;
const float Inv255 = 1. / 255.;
const vec4 PackFactors = vec4( 1.0, 256.0, 256.0 * 256.0, 256.0 * 256.0 * 256.0 );
const vec2 UnpackFactors2 = vec2( UnpackDownscale, 1.0 / PackFactors.g );
const vec3 UnpackFactors3 = vec3( UnpackDownscale / PackFactors.rg, 1.0 / PackFactors.b );
const vec4 UnpackFactors4 = vec4( UnpackDownscale / PackFactors.rgb, 1.0 / PackFactors.a );
vec4 packDepthToRGBA( const in float v ) {
	if( v <= 0.0 )
		return vec4( 0., 0., 0., 0. );
	if( v >= 1.0 )
		return vec4( 1., 1., 1., 1. );
	float vuf;
	float af = modf( v * PackFactors.a, vuf );
	float bf = modf( vuf * ShiftRight8, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec4( vuf * Inv255, gf * PackUpscale, bf * PackUpscale, af );
}
vec3 packDepthToRGB( const in float v ) {
	if( v <= 0.0 )
		return vec3( 0., 0., 0. );
	if( v >= 1.0 )
		return vec3( 1., 1., 1. );
	float vuf;
	float bf = modf( v * PackFactors.b, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec3( vuf * Inv255, gf * PackUpscale, bf );
}
vec2 packDepthToRG( const in float v ) {
	if( v <= 0.0 )
		return vec2( 0., 0. );
	if( v >= 1.0 )
		return vec2( 1., 1. );
	float vuf;
	float gf = modf( v * 256., vuf );
	return vec2( vuf * Inv255, gf );
}
float unpackRGBAToDepth( const in vec4 v ) {
	return dot( v, UnpackFactors4 );
}
float unpackRGBToDepth( const in vec3 v ) {
	return dot( v, UnpackFactors3 );
}
float unpackRGToDepth( const in vec2 v ) {
	return v.r * UnpackFactors2.r + v.g * UnpackFactors2.g;
}
vec4 pack2HalfToRGBA( const in vec2 v ) {
	vec4 r = vec4( v.x, fract( v.x * 255.0 ), v.y, fract( v.y * 255.0 ) );
	return vec4( r.x - r.y / 255.0, r.y, r.z - r.w / 255.0, r.w );
}
vec2 unpackRGBATo2Half( const in vec4 v ) {
	return vec2( v.x + ( v.y / 255.0 ), v.z + ( v.w / 255.0 ) );
}
float viewZToOrthographicDepth( const in float viewZ, const in float near, const in float far ) {
	return ( viewZ + near ) / ( near - far );
}
float orthographicDepthToViewZ( const in float depth, const in float near, const in float far ) {
	#ifdef USE_REVERSED_DEPTH_BUFFER
	
		return depth * ( far - near ) - far;
	#else
		return depth * ( near - far ) - near;
	#endif
}
float viewZToPerspectiveDepth( const in float viewZ, const in float near, const in float far ) {
	return ( ( near + viewZ ) * far ) / ( ( far - near ) * viewZ );
}
float perspectiveDepthToViewZ( const in float depth, const in float near, const in float far ) {
	
	#ifdef USE_REVERSED_DEPTH_BUFFER
		return ( near * far ) / ( ( near - far ) * depth - near );
	#else
		return ( near * far ) / ( ( far - near ) * depth - far );
	#endif
}`,F0=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,O0=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,B0=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,k0=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,z0=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,H0=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,G0=`#if NUM_SPOT_LIGHT_COORDS > 0
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#if NUM_SPOT_LIGHT_MAPS > 0
	uniform sampler2D spotLightMap[ NUM_SPOT_LIGHT_MAPS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
		#define SUN_LIGHT_CASCADES 2
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow sunShadowMap[ NUM_SUN_LIGHT_SHADOWS ];
		#else
			uniform sampler2D sunShadowMap[ NUM_SUN_LIGHT_SHADOWS ];
		#endif
		uniform mat4 sunShadowMatrix[ NUM_SUN_LIGHT_SHADOWS * SUN_LIGHT_CASCADES ];
		uniform vec4 sunShadowCascade[ NUM_SUN_LIGHT_SHADOWS * SUN_LIGHT_CASCADES ];
		varying vec4 vSunShadowWorldPosition;
		varying vec3 vSunShadowWorldNormal;
		struct SunLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SunLightShadow sunLightShadows[ NUM_SUN_LIGHT_SHADOWS ];
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#else
			uniform sampler2D directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		#endif
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform sampler2DShadow spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#else
			uniform sampler2D spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		#endif
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#if defined( SHADOWMAP_TYPE_PCF )
			uniform samplerCubeShadow pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#elif defined( SHADOWMAP_TYPE_BASIC )
			uniform samplerCube pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		#endif
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float interleavedGradientNoise( vec2 position ) {
			return fract( 52.9829189 * fract( dot( position, vec2( 0.06711056, 0.00583715 ) ) ) );
		}
		vec2 vogelDiskSample( int sampleIndex, int samplesCount, float phi ) {
			const float goldenAngle = 2.399963229728653;
			float r = sqrt( ( float( sampleIndex ) + 0.5 ) / float( samplesCount ) );
			float theta = float( sampleIndex ) * goldenAngle + phi;
			return vec2( cos( theta ), sin( theta ) ) * r;
		}
	#endif
	#if defined( SHADOWMAP_TYPE_PCF )
		float getShadow( sampler2DShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
				vec2 radius = shadowRadius * texelSize;
				float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
				shadow = (
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 0, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 1, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 2, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 3, 5, phi ) * radius, shadowCoord.z ) ) +
					texture( shadowMap, vec3( shadowCoord.xy + vogelDiskSample( 4, 5, phi ) * radius, shadowCoord.z ) )
				) * 0.2;
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#elif defined( SHADOWMAP_TYPE_VSM )
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				vec2 distribution = texture2D( shadowMap, shadowCoord.xy ).rg;
				float mean = distribution.x;
				float variance = distribution.y * distribution.y;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					float hard_shadow = step( mean, shadowCoord.z );
				#else
					float hard_shadow = step( shadowCoord.z, mean );
				#endif
				
				if ( hard_shadow == 1.0 ) {
					shadow = 1.0;
				} else {
					variance = max( variance, 0.0000001 );
					float d = shadowCoord.z - mean;
					float p_max = variance / ( variance + d * d );
					p_max = clamp( ( p_max - 0.3 ) / 0.65, 0.0, 1.0 );
					shadow = max( hard_shadow, p_max );
				}
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#else
		float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
			float shadow = 1.0;
			shadowCoord.xyz /= shadowCoord.w;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				shadowCoord.z -= shadowBias;
			#else
				shadowCoord.z += shadowBias;
			#endif
			bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
			bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
			if ( frustumTest ) {
				float depth = texture2D( shadowMap, shadowCoord.xy ).r;
				#ifdef USE_REVERSED_DEPTH_BUFFER
					shadow = step( depth, shadowCoord.z );
				#else
					shadow = step( shadowCoord.z, depth );
				#endif
			}
			return mix( 1.0, shadow, shadowIntensity );
		}
	#endif
	#if NUM_SUN_LIGHT_SHADOWS > 0
		float getSunShadow(
			#if defined( SHADOWMAP_TYPE_PCF )
				sampler2DShadow shadowMap,
			#else
				sampler2D shadowMap,
			#endif
			SunLightShadow sunLightShadow,
			int shadowIndex
		) {
			vec4 shadowWorldPosition = vec4( vSunShadowWorldPosition.xyz + vSunShadowWorldNormal * sunLightShadow.shadowNormalBias, 1.0 );
			float viewDepth = vSunShadowWorldPosition.w;
			int cascadeOffset = shadowIndex * SUN_LIGHT_CASCADES;
			float shadow = 1.0;
			for ( int i = SUN_LIGHT_CASCADES - 1; i >= 0; i -- ) {
				vec4 cascade = sunShadowCascade[ cascadeOffset + i ];
				if ( viewDepth >= cascade.x && viewDepth < cascade.y ) {
					float cascadeShadow = getShadow(
						shadowMap,
						sunLightShadow.shadowMapSize,
						sunLightShadow.shadowIntensity,
						sunLightShadow.shadowBias,
						sunLightShadow.shadowRadius,
						sunShadowMatrix[ cascadeOffset + i ] * shadowWorldPosition
					);
					shadow = mix( cascadeShadow, shadow, smoothstep( cascade.z, cascade.y, viewDepth ) );
				}
			}
			return shadow;
		}
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
	#if defined( SHADOWMAP_TYPE_PCF )
	float getPointShadow( samplerCubeShadow shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 bd3D = normalize( lightToPosition );
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			float lightDistance = length( lightToPosition );
			float depthRange = shadowCameraFar - shadowCameraNear;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				float depthA = - shadowCameraNear / depthRange - shadowBias;
				float depthB = shadowCameraNear * shadowCameraFar / ( depthRange * lightDistance );
			#else
				float depthA = shadowCameraFar / depthRange + shadowBias;
				float depthB = - shadowCameraNear * shadowCameraFar / ( depthRange * lightDistance );
			#endif
			float texelSize = shadowRadius / shadowMapSize.x;
			vec3 absDir = abs( bd3D );
			vec3 tangent = absDir.x > absDir.z ? vec3( 0.0, 1.0, 0.0 ) : vec3( 1.0, 0.0, 0.0 );
			tangent = normalize( cross( bd3D, tangent ) );
			vec3 bitangent = cross( bd3D, tangent );
			float phi = interleavedGradientNoise( gl_FragCoord.xy ) * PI2;
			shadow = 0.0;
			for ( int i = 0; i < 5; i ++ ) {
				vec2 offset = vogelDiskSample( i, 5, phi );
				vec3 direction = bd3D + ( tangent * offset.x + bitangent * offset.y ) * texelSize;
				vec3 absDirection = abs( direction );
				float dp = depthA + depthB / max( max( absDirection.x, absDirection.y ), absDirection.z );
				shadow += texture( shadowMap, vec4( direction, dp ) );
			}
			shadow *= 0.2;
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#elif defined( SHADOWMAP_TYPE_BASIC )
	float getPointShadow( samplerCube shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		vec3 absVec = abs( lightToPosition );
		float viewSpaceZ = max( max( absVec.x, absVec.y ), absVec.z );
		if ( viewSpaceZ - shadowCameraFar <= 0.0 && viewSpaceZ - shadowCameraNear >= 0.0 ) {
			float dp = ( shadowCameraFar * ( viewSpaceZ - shadowCameraNear ) ) / ( viewSpaceZ * ( shadowCameraFar - shadowCameraNear ) );
			dp += shadowBias;
			vec3 bd3D = normalize( lightToPosition );
			float depth = textureCube( shadowMap, bd3D ).r;
			#ifdef USE_REVERSED_DEPTH_BUFFER
				depth = 1.0 - depth;
			#endif
			shadow = step( dp, depth );
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	#endif
	#endif
#endif`,V0=`#if NUM_SPOT_LIGHT_COORDS > 0
	uniform mat4 spotLightMatrix[ NUM_SPOT_LIGHT_COORDS ];
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
		varying vec4 vSunShadowWorldPosition;
		varying vec3 vSunShadowWorldNormal;
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform mat4 directionalShadowMatrix[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform mat4 pointShadowMatrix[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
#endif`,W0=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_SUN_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
	#ifdef HAS_NORMAL
		vec3 shadowWorldNormal = transformNormalByInverseViewMatrix( transformedNormal, viewMatrix );
	#else
		vec3 shadowWorldNormal = vec3( 0.0 );
	#endif
	vec4 shadowWorldPosition;
#endif
#if defined( USE_SHADOWMAP )
	#if NUM_SUN_LIGHT_SHADOWS > 0
		vSunShadowWorldPosition = vec4( worldPosition.xyz, - mvPosition.z );
		vSunShadowWorldNormal = shadowWorldNormal;
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * directionalLightShadows[ i ].shadowNormalBias, 0 );
			vDirectionalShadowCoord[ i ] = directionalShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * pointLightShadows[ i ].shadowNormalBias, 0 );
			vPointShadowCoord[ i ] = pointShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
#endif
#if NUM_SPOT_LIGHT_COORDS > 0
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_COORDS; i ++ ) {
		shadowWorldPosition = worldPosition;
		#if ( defined( USE_SHADOWMAP ) && UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
			shadowWorldPosition.xyz += shadowWorldNormal * spotLightShadows[ i ].shadowNormalBias;
		#endif
		vSpotLightCoord[ i ] = spotLightMatrix[ i ] * shadowWorldPosition;
	}
	#pragma unroll_loop_end
#endif`,X0=`float getShadowMask() {
	float shadow = 1.0;
	#ifdef USE_SHADOWMAP
	#if NUM_SUN_LIGHT_SHADOWS > 0
	SunLightShadow sunLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SUN_LIGHT_SHADOWS; i ++ ) {
		sunLight = sunLightShadows[ i ];
		shadow *= receiveShadow ? getSunShadow( sunShadowMap[ i ], sunLight, UNROLLED_LOOP_INDEX ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
		directionalLight = directionalLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( directionalShadowMap[ i ], directionalLight.shadowMapSize, directionalLight.shadowIntensity, directionalLight.shadowBias, directionalLight.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_SHADOWS; i ++ ) {
		spotLight = spotLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( spotShadowMap[ i ], spotLight.shadowMapSize, spotLight.shadowIntensity, spotLight.shadowBias, spotLight.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0 && ( defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_BASIC ) )
	PointLightShadow pointLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
		pointLight = pointLightShadows[ i ];
		shadow *= receiveShadow ? getPointShadow( pointShadowMap[ i ], pointLight.shadowMapSize, pointLight.shadowIntensity, pointLight.shadowBias, pointLight.shadowRadius, vPointShadowCoord[ i ], pointLight.shadowCameraNear, pointLight.shadowCameraFar ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#endif
	return shadow;
}`,q0=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,Y0=`#ifdef USE_SKINNING
	uniform mat4 bindMatrix;
	uniform mat4 bindMatrixInverse;
	uniform highp sampler2D boneTexture;
	mat4 getBoneMatrix( const in float i ) {
		int size = textureSize( boneTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( boneTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( boneTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( boneTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( boneTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,$0=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,Z0=`#ifdef USE_SKINNING
	mat4 skinMatrix = mat4( 0.0 );
	skinMatrix += skinWeight.x * boneMatX;
	skinMatrix += skinWeight.y * boneMatY;
	skinMatrix += skinWeight.z * boneMatZ;
	skinMatrix += skinWeight.w * boneMatW;
	skinMatrix = bindMatrixInverse * skinMatrix * bindMatrix;
	objectNormal = vec4( skinMatrix * vec4( objectNormal, 0.0 ) ).xyz;
	#ifdef USE_TANGENT
		objectTangent = vec4( skinMatrix * vec4( objectTangent, 0.0 ) ).xyz;
	#endif
#endif`,J0=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,K0=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,Q0=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,j0=`#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
uniform float toneMappingExposure;
vec3 LinearToneMapping( vec3 color ) {
	return saturate( toneMappingExposure * color );
}
vec3 ReinhardToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	return saturate( color / ( vec3( 1.0 ) + color ) );
}
vec3 CineonToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	color = max( vec3( 0.0 ), color - 0.004 );
	return pow( ( color * ( 6.2 * color + 0.5 ) ) / ( color * ( 6.2 * color + 1.7 ) + 0.06 ), vec3( 2.2 ) );
}
vec3 RRTAndODTFit( vec3 v ) {
	vec3 a = v * ( v + 0.0245786 ) - 0.000090537;
	vec3 b = v * ( 0.983729 * v + 0.4329510 ) + 0.238081;
	return a / b;
}
vec3 ACESFilmicToneMapping( vec3 color ) {
	const mat3 ACESInputMat = mat3(
		vec3( 0.59719, 0.07600, 0.02840 ),		vec3( 0.35458, 0.90834, 0.13383 ),
		vec3( 0.04823, 0.01566, 0.83777 )
	);
	const mat3 ACESOutputMat = mat3(
		vec3(  1.60475, -0.10208, -0.00327 ),		vec3( -0.53108,  1.10813, -0.07276 ),
		vec3( -0.07367, -0.00605,  1.07602 )
	);
	color *= toneMappingExposure / 0.6;
	color = ACESInputMat * color;
	color = RRTAndODTFit( color );
	color = ACESOutputMat * color;
	return saturate( color );
}
const mat3 LINEAR_REC2020_TO_LINEAR_SRGB = mat3(
	vec3( 1.6605, - 0.1246, - 0.0182 ),
	vec3( - 0.5876, 1.1329, - 0.1006 ),
	vec3( - 0.0728, - 0.0083, 1.1187 )
);
const mat3 LINEAR_SRGB_TO_LINEAR_REC2020 = mat3(
	vec3( 0.6274, 0.0691, 0.0164 ),
	vec3( 0.3293, 0.9195, 0.0880 ),
	vec3( 0.0433, 0.0113, 0.8956 )
);
vec3 agxDefaultContrastApprox( vec3 x ) {
	vec3 x2 = x * x;
	vec3 x4 = x2 * x2;
	return + 15.5 * x4 * x2
		- 40.14 * x4 * x
		+ 31.96 * x4
		- 6.868 * x2 * x
		+ 0.4298 * x2
		+ 0.1191 * x
		- 0.00232;
}
vec3 AgXToneMapping( vec3 color ) {
	const mat3 AgXInsetMatrix = mat3(
		vec3( 0.856627153315983, 0.137318972929847, 0.11189821299995 ),
		vec3( 0.0951212405381588, 0.761241990602591, 0.0767994186031903 ),
		vec3( 0.0482516061458583, 0.101439036467562, 0.811302368396859 )
	);
	const mat3 AgXOutsetMatrix = mat3(
		vec3( 1.1271005818144368, - 0.1413297634984383, - 0.14132976349843826 ),
		vec3( - 0.11060664309660323, 1.157823702216272, - 0.11060664309660294 ),
		vec3( - 0.016493938717834573, - 0.016493938717834257, 1.2519364065950405 )
	);
	const float AgxMinEv = - 12.47393;	const float AgxMaxEv = 4.026069;
	color *= toneMappingExposure;
	color = LINEAR_SRGB_TO_LINEAR_REC2020 * color;
	color = AgXInsetMatrix * color;
	color = max( color, 1e-10 );	color = log2( color );
	color = ( color - AgxMinEv ) / ( AgxMaxEv - AgxMinEv );
	color = clamp( color, 0.0, 1.0 );
	color = agxDefaultContrastApprox( color );
	color = AgXOutsetMatrix * color;
	color = pow( max( vec3( 0.0 ), color ), vec3( 2.2 ) );
	color = LINEAR_REC2020_TO_LINEAR_SRGB * color;
	color = clamp( color, 0.0, 1.0 );
	return color;
}
vec3 NeutralToneMapping( vec3 color ) {
	const float StartCompression = 0.8 - 0.04;
	const float Desaturation = 0.15;
	color *= toneMappingExposure;
	float x = min( color.r, min( color.g, color.b ) );
	float offset = x < 0.08 ? x - 6.25 * x * x : 0.04;
	color -= offset;
	float peak = max( color.r, max( color.g, color.b ) );
	if ( peak < StartCompression ) return color;
	float d = 1. - StartCompression;
	float newPeak = 1. - d * d / ( peak + d - StartCompression );
	color *= newPeak / peak;
	float g = 1. - 1. / ( Desaturation * ( peak - newPeak ) + 1. );
	return mix( color, vec3( newPeak ), g );
}
vec3 CustomToneMapping( vec3 color ) { return color; }`,t_=`#ifdef USE_TRANSMISSION
	material.transmission = transmission;
	material.transmissionAlpha = 1.0;
	material.thickness = thickness;
	material.attenuationDistance = attenuationDistance;
	material.attenuationColor = attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		material.transmission *= texture2D( transmissionMap, vTransmissionMapUv ).r;
	#endif
	#ifdef USE_THICKNESSMAP
		material.thickness *= texture2D( thicknessMap, vThicknessMapUv ).g;
	#endif
	vec3 pos = vWorldPosition;
	vec3 v = normalize( cameraPosition - pos );
	vec3 n = transformNormalByInverseViewMatrix( normal, viewMatrix );
	vec4 transmitted = getIBLVolumeRefraction(
		n, v, material.roughness, material.diffuseContribution, material.specularColorBlended, material.specularF90,
		pos, modelMatrix, viewMatrix, projectionMatrix, material.dispersion, material.ior, material.thickness,
		material.attenuationColor, material.attenuationDistance );
	material.transmissionAlpha = mix( material.transmissionAlpha, transmitted.a, material.transmission );
	totalDiffuse = mix( totalDiffuse, transmitted.rgb, material.transmission );
#endif`,e_=`#ifdef USE_TRANSMISSION
	uniform float transmission;
	uniform float thickness;
	uniform float attenuationDistance;
	uniform vec3 attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		uniform sampler2D transmissionMap;
	#endif
	#ifdef USE_THICKNESSMAP
		uniform sampler2D thicknessMap;
	#endif
	uniform vec2 transmissionSamplerSize;
	uniform sampler2D transmissionSamplerMap;
	uniform mat4 modelMatrix;
	uniform mat4 projectionMatrix;
	varying vec3 vWorldPosition;
	float w0( float a ) {
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - a + 3.0 ) - 3.0 ) + 1.0 );
	}
	float w1( float a ) {
		return ( 1.0 / 6.0 ) * ( a *  a * ( 3.0 * a - 6.0 ) + 4.0 );
	}
	float w2( float a ){
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - 3.0 * a + 3.0 ) + 3.0 ) + 1.0 );
	}
	float w3( float a ) {
		return ( 1.0 / 6.0 ) * ( a * a * a );
	}
	float g0( float a ) {
		return w0( a ) + w1( a );
	}
	float g1( float a ) {
		return w2( a ) + w3( a );
	}
	float h0( float a ) {
		return - 1.0 + w1( a ) / ( w0( a ) + w1( a ) );
	}
	float h1( float a ) {
		return 1.0 + w3( a ) / ( w2( a ) + w3( a ) );
	}
	vec4 bicubic( sampler2D tex, vec2 uv, vec4 texelSize, float lod ) {
		uv = uv * texelSize.zw + 0.5;
		vec2 iuv = floor( uv );
		vec2 fuv = fract( uv );
		float g0x = g0( fuv.x );
		float g1x = g1( fuv.x );
		float h0x = h0( fuv.x );
		float h1x = h1( fuv.x );
		float h0y = h0( fuv.y );
		float h1y = h1( fuv.y );
		vec2 p0 = ( vec2( iuv.x + h0x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p1 = ( vec2( iuv.x + h1x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p2 = ( vec2( iuv.x + h0x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		vec2 p3 = ( vec2( iuv.x + h1x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		return g0( fuv.y ) * ( g0x * textureLod( tex, p0, lod ) + g1x * textureLod( tex, p1, lod ) ) +
			g1( fuv.y ) * ( g0x * textureLod( tex, p2, lod ) + g1x * textureLod( tex, p3, lod ) );
	}
	vec4 textureBicubic( sampler2D sampler, vec2 uv, float lod ) {
		vec2 fLodSize = vec2( textureSize( sampler, int( lod ) ) );
		vec2 cLodSize = vec2( textureSize( sampler, int( lod + 1.0 ) ) );
		vec2 fLodSizeInv = 1.0 / fLodSize;
		vec2 cLodSizeInv = 1.0 / cLodSize;
		vec4 fSample = bicubic( sampler, uv, vec4( fLodSizeInv, fLodSize ), floor( lod ) );
		vec4 cSample = bicubic( sampler, uv, vec4( cLodSizeInv, cLodSize ), ceil( lod ) );
		return mix( fSample, cSample, fract( lod ) );
	}
	vec3 getVolumeTransmissionRay( const in vec3 n, const in vec3 v, const in float thickness, const in float ior, const in mat4 modelMatrix ) {
		vec3 refractionVector = refract( - v, normalize( n ), 1.0 / ior );
		vec3 modelScale;
		modelScale.x = length( vec3( modelMatrix[ 0 ].xyz ) );
		modelScale.y = length( vec3( modelMatrix[ 1 ].xyz ) );
		modelScale.z = length( vec3( modelMatrix[ 2 ].xyz ) );
		return normalize( refractionVector ) * thickness * modelScale;
	}
	float applyIorToRoughness( const in float roughness, const in float ior ) {
		return roughness * clamp( ior * 2.0 - 2.0, 0.0, 1.0 );
	}
	vec4 getTransmissionSample( const in vec2 fragCoord, const in float roughness, const in float ior ) {
		float lod = log2( transmissionSamplerSize.x ) * applyIorToRoughness( roughness, ior );
		return textureBicubic( transmissionSamplerMap, fragCoord.xy, lod );
	}
	vec3 volumeAttenuation( const in float transmissionDistance, const in vec3 attenuationColor, const in float attenuationDistance ) {
		if ( isinf( attenuationDistance ) ) {
			return vec3( 1.0 );
		} else {
			vec3 attenuationCoefficient = -log( attenuationColor ) / attenuationDistance;
			vec3 transmittance = exp( - attenuationCoefficient * transmissionDistance );			return transmittance;
		}
	}
	vec4 getIBLVolumeRefraction( const in vec3 n, const in vec3 v, const in float roughness, const in vec3 diffuseColor,
		const in vec3 specularColor, const in float specularF90, const in vec3 position, const in mat4 modelMatrix,
		const in mat4 viewMatrix, const in mat4 projMatrix, const in float dispersion, const in float ior, const in float thickness,
		const in vec3 attenuationColor, const in float attenuationDistance ) {
		vec4 transmittedLight;
		vec3 transmittance;
		#ifdef USE_DISPERSION
			float halfSpread = ( ior - 1.0 ) * 0.025 * dispersion;
			vec3 iors = vec3( ior - halfSpread, ior, ior + halfSpread );
			for ( int i = 0; i < 3; i ++ ) {
				vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, iors[ i ], modelMatrix );
				vec3 refractedRayExit = position + transmissionRay;
				vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
				vec2 refractionCoords = ndcPos.xy / ndcPos.w;
				refractionCoords += 1.0;
				refractionCoords /= 2.0;
				vec4 transmissionSample = getTransmissionSample( refractionCoords, roughness, iors[ i ] );
				transmittedLight[ i ] = transmissionSample[ i ];
				transmittedLight.a += transmissionSample.a;
				transmittance[ i ] = diffuseColor[ i ] * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance )[ i ];
			}
			transmittedLight.a /= 3.0;
		#else
			vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, ior, modelMatrix );
			vec3 refractedRayExit = position + transmissionRay;
			vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
			vec2 refractionCoords = ndcPos.xy / ndcPos.w;
			refractionCoords += 1.0;
			refractionCoords /= 2.0;
			transmittedLight = getTransmissionSample( refractionCoords, roughness, ior );
			transmittance = diffuseColor * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance );
		#endif
		vec3 attenuatedColor = transmittance * transmittedLight.rgb;
		vec3 F = EnvironmentBRDF( n, v, specularColor, specularF90, roughness );
		float transmittanceFactor = ( transmittance.r + transmittance.g + transmittance.b ) / 3.0;
		return vec4( ( 1.0 - F ) * attenuatedColor, 1.0 - ( 1.0 - transmittedLight.a ) * transmittanceFactor );
	}
#endif`,n_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	varying vec2 vDiffuseRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_SPECULARMAP
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,i_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	uniform mat3 mapTransform;
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	uniform mat3 alphaMapTransform;
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	uniform mat3 lightMapTransform;
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	uniform mat3 aoMapTransform;
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	uniform mat3 bumpMapTransform;
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	uniform mat3 normalMapTransform;
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_DISPLACEMENTMAP
	uniform mat3 displacementMapTransform;
	varying vec2 vDisplacementMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	uniform mat3 emissiveMapTransform;
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	uniform mat3 metalnessMapTransform;
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	uniform mat3 roughnessMapTransform;
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	uniform mat3 diffuseRoughnessMapTransform;
	varying vec2 vDiffuseRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	uniform mat3 anisotropyMapTransform;
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	uniform mat3 clearcoatMapTransform;
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform mat3 clearcoatNormalMapTransform;
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform mat3 clearcoatRoughnessMapTransform;
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	uniform mat3 sheenColorMapTransform;
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	uniform mat3 sheenRoughnessMapTransform;
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	uniform mat3 iridescenceMapTransform;
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform mat3 iridescenceThicknessMapTransform;
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SPECULARMAP
	uniform mat3 specularMapTransform;
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	uniform mat3 specularColorMapTransform;
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	uniform mat3 specularIntensityMapTransform;
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,s_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	vUv = vec3( uv, 1 ).xy;
#endif
#ifdef USE_MAP
	vMapUv = ( mapTransform * vec3( MAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ALPHAMAP
	vAlphaMapUv = ( alphaMapTransform * vec3( ALPHAMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_LIGHTMAP
	vLightMapUv = ( lightMapTransform * vec3( LIGHTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_AOMAP
	vAoMapUv = ( aoMapTransform * vec3( AOMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_BUMPMAP
	vBumpMapUv = ( bumpMapTransform * vec3( BUMPMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_NORMALMAP
	vNormalMapUv = ( normalMapTransform * vec3( NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DISPLACEMENTMAP
	vDisplacementMapUv = ( displacementMapTransform * vec3( DISPLACEMENTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_EMISSIVEMAP
	vEmissiveMapUv = ( emissiveMapTransform * vec3( EMISSIVEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_METALNESSMAP
	vMetalnessMapUv = ( metalnessMapTransform * vec3( METALNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ROUGHNESSMAP
	vRoughnessMapUv = ( roughnessMapTransform * vec3( ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DIFFUSE_ROUGHNESSMAP
	vDiffuseRoughnessMapUv = ( diffuseRoughnessMapTransform * vec3( DIFFUSE_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ANISOTROPYMAP
	vAnisotropyMapUv = ( anisotropyMapTransform * vec3( ANISOTROPYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOATMAP
	vClearcoatMapUv = ( clearcoatMapTransform * vec3( CLEARCOATMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	vClearcoatNormalMapUv = ( clearcoatNormalMapTransform * vec3( CLEARCOAT_NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	vClearcoatRoughnessMapUv = ( clearcoatRoughnessMapTransform * vec3( CLEARCOAT_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCEMAP
	vIridescenceMapUv = ( iridescenceMapTransform * vec3( IRIDESCENCEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	vIridescenceThicknessMapUv = ( iridescenceThicknessMapTransform * vec3( IRIDESCENCE_THICKNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_COLORMAP
	vSheenColorMapUv = ( sheenColorMapTransform * vec3( SHEEN_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	vSheenRoughnessMapUv = ( sheenRoughnessMapTransform * vec3( SHEEN_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULARMAP
	vSpecularMapUv = ( specularMapTransform * vec3( SPECULARMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_COLORMAP
	vSpecularColorMapUv = ( specularColorMapTransform * vec3( SPECULAR_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	vSpecularIntensityMapUv = ( specularIntensityMapTransform * vec3( SPECULAR_INTENSITYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_TRANSMISSIONMAP
	vTransmissionMapUv = ( transmissionMapTransform * vec3( TRANSMISSIONMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_THICKNESSMAP
	vThicknessMapUv = ( thicknessMapTransform * vec3( THICKNESSMAP_UV, 1 ) ).xy;
#endif`,r_=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,o_=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,a_=`uniform sampler2D t2D;
uniform float backgroundIntensity;
varying vec2 vUv;
void main() {
	vec4 texColor = texture2D( t2D, vUv );
	#ifdef DECODE_VIDEO_TEXTURE
		texColor = vec4( mix( pow( texColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), texColor.rgb * 0.0773993808, vec3( lessThanEqual( texColor.rgb, vec3( 0.04045 ) ) ) ), texColor.w );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,l_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,c_=`uniform float backgroundBlurriness;
uniform float backgroundIntensity;
uniform mat3 backgroundRotation;
varying vec3 vWorldDirection;
#include <envmap_common_pars_fragment>
void main() {
	#ifdef ENVMAP_TYPE_PMREM
		vec4 texColor = textureLod( envMap, backgroundRotation * vWorldDirection, roughnessToMip( backgroundBlurriness ) );
	#else
		vec4 texColor = textureCube( envMap, backgroundRotation * vWorldDirection );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,h_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,u_=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,f_=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
varying vec2 vHighPrecisionZW;
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vHighPrecisionZW = gl_Position.zw;
}`,d_=`#if DEPTH_PACKING == 3200
	uniform float opacity;
#endif
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
varying vec2 vHighPrecisionZW;
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#if DEPTH_PACKING == 3200
		diffuseColor.a = opacity;
	#endif
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <logdepthbuf_fragment>
	#ifdef USE_REVERSED_DEPTH_BUFFER
		float fragCoordZ = vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ];
	#else
		float fragCoordZ = 0.5 * vHighPrecisionZW[ 0 ] / vHighPrecisionZW[ 1 ] + 0.5;
	#endif
	#if DEPTH_PACKING == 3200
		gl_FragColor = vec4( vec3( 1.0 - fragCoordZ ), opacity );
	#elif DEPTH_PACKING == 3201
		gl_FragColor = packDepthToRGBA( fragCoordZ );
	#elif DEPTH_PACKING == 3202
		gl_FragColor = vec4( packDepthToRGB( fragCoordZ ), 1.0 );
	#elif DEPTH_PACKING == 3203
		gl_FragColor = vec4( packDepthToRG( fragCoordZ ), 0.0, 1.0 );
	#endif
}`,p_=`#define DISTANCE
varying vec3 vWorldPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <worldpos_vertex>
	#include <clipping_planes_vertex>
	vWorldPosition = worldPosition.xyz;
}`,m_=`#define DISTANCE
uniform vec3 referencePosition;
uniform float nearDistance;
uniform float farDistance;
varying vec3 vWorldPosition;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	float dist = length( vWorldPosition - referencePosition );
	dist = ( dist - nearDistance ) / ( farDistance - nearDistance );
	dist = saturate( dist );
	gl_FragColor = vec4( dist, 0.0, 0.0, 1.0 );
}`,g_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,__=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,x_=`uniform float scale;
attribute float lineDistance;
varying float vLineDistance;
#include <common>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	vLineDistance = scale * lineDistance;
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,y_=`uniform vec3 diffuse;
uniform float opacity;
uniform float dashSize;
uniform float totalSize;
varying float vLineDistance;
#include <common>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	if ( mod( vLineDistance, totalSize ) > dashSize ) {
		discard;
	}
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,v_=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#if defined ( USE_ENVMAP ) || defined ( USE_SKINNING )
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinbase_vertex>
		#include <skinnormal_vertex>
		#include <defaultnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <fog_vertex>
}`,M_=`uniform vec3 diffuse;
uniform float opacity;
#ifndef FLAT_SHADED
	varying vec3 vNormal;
#endif
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		reflectedLight.indirectDiffuse += lightMapTexel.rgb * lightMapIntensity * RECIPROCAL_PI;
	#else
		reflectedLight.indirectDiffuse += vec3( 1.0 );
	#endif
	#include <aomap_fragment>
	reflectedLight.indirectDiffuse *= diffuseColor.rgb;
	vec3 outgoingLight = reflectedLight.indirectDiffuse;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,S_=`#define LAMBERT
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,b_=`#define LAMBERT
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_lambert_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_lambert_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,w_=`#define MATCAP
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <displacementmap_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
	vViewPosition = - mvPosition.xyz;
}`,T_=`#define MATCAP
uniform vec3 diffuse;
uniform float opacity;
uniform sampler2D matcap;
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	vec3 viewDir = normalize( vViewPosition );
	vec3 x = normalize( vec3( viewDir.z, 0.0, - viewDir.x ) );
	vec3 y = cross( viewDir, x );
	vec2 uv = vec2( dot( x, normal ), dot( y, normal ) ) * 0.495 + 0.5;
	#ifdef USE_MATCAP
		vec4 matcapColor = texture2D( matcap, uv );
	#else
		vec4 matcapColor = vec4( vec3( mix( 0.2, 0.8, uv.y ) ), 1.0 );
	#endif
	vec3 outgoingLight = diffuseColor.rgb * matcapColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,E_=`#define NORMAL
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	vViewPosition = - mvPosition.xyz;
#endif
}`,A_=`#define NORMAL
uniform float opacity;
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <uv_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 0.0, 0.0, 0.0, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	gl_FragColor = vec4( normalize( normal ) * 0.5 + 0.5, diffuseColor.a );
	#ifdef OPAQUE
		gl_FragColor.a = 1.0;
	#endif
}`,R_=`#define PHONG
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,C_=`#define PHONG
uniform vec3 diffuse;
uniform vec3 emissive;
uniform vec3 specular;
uniform float shininess;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_phong_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_phong_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + reflectedLight.directSpecular + reflectedLight.indirectSpecular + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,P_=`#define STANDARD
varying vec3 vViewPosition;
#ifdef USE_TRANSMISSION
	varying vec3 vWorldPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
#ifdef USE_TRANSMISSION
	vWorldPosition = worldPosition.xyz;
#endif
}`,I_=`#define STANDARD
#ifdef PHYSICAL
	#define IOR
	#define USE_SPECULAR
#endif
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float roughness;
uniform float metalness;
uniform float opacity;
#ifdef IOR
	uniform float ior;
#endif
#ifdef USE_SPECULAR
	uniform float specularIntensity;
	uniform vec3 specularColor;
	#ifdef USE_SPECULAR_COLORMAP
		uniform sampler2D specularColorMap;
	#endif
	#ifdef USE_SPECULAR_INTENSITYMAP
		uniform sampler2D specularIntensityMap;
	#endif
#endif
#ifdef USE_CLEARCOAT
	uniform float clearcoat;
	uniform float clearcoatRoughness;
#endif
#ifdef USE_DIFFUSE_ROUGHNESS
	uniform float diffuseRoughness;
	#ifdef USE_DIFFUSE_ROUGHNESSMAP
		uniform sampler2D diffuseRoughnessMap;
	#endif
#endif
#ifdef USE_DISPERSION
	uniform float dispersion;
#endif
#ifdef USE_RETROREFLECTION
	uniform float retroreflectivity;
#endif
#ifdef USE_IRIDESCENCE
	uniform float iridescence;
	uniform float iridescenceIOR;
	uniform float iridescenceThicknessMinimum;
	uniform float iridescenceThicknessMaximum;
#endif
#ifdef USE_SHEEN
	uniform vec3 sheenColor;
	uniform float sheenRoughness;
	#ifdef USE_SHEEN_COLORMAP
		uniform sampler2D sheenColorMap;
	#endif
	#ifdef USE_SHEEN_ROUGHNESSMAP
		uniform sampler2D sheenRoughnessMap;
	#endif
#endif
#ifdef USE_ANISOTROPY
	uniform vec2 anisotropyVector;
	#ifdef USE_ANISOTROPYMAP
		uniform sampler2D anisotropyMap;
	#endif
#endif
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <iridescence_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_physical_pars_fragment>
#include <transmission_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <clearcoat_pars_fragment>
#include <iridescence_pars_fragment>
#include <roughnessmap_pars_fragment>
#include <metalnessmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <roughnessmap_fragment>
	#include <metalnessmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <clearcoat_normal_fragment_begin>
	#include <clearcoat_normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_physical_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 totalDiffuse = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse;
	vec3 totalSpecular = reflectedLight.directSpecular + reflectedLight.indirectSpecular;
	#include <transmission_fragment>
	vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;
	#ifdef USE_SHEEN
 
		outgoingLight = outgoingLight + sheenSpecularDirect + sheenSpecularIndirect;
 
 	#endif
	#ifdef USE_CLEARCOAT
		float dotNVcc = saturate( dot( geometryClearcoatNormal, geometryViewDir ) );
		vec3 Fcc = F_Schlick( material.clearcoatF0, material.clearcoatF90, dotNVcc );
		outgoingLight = outgoingLight * ( 1.0 - material.clearcoat * Fcc ) + ( clearcoatSpecularDirect + clearcoatSpecularIndirect ) * material.clearcoat;
	#endif
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,L_=`#define TOON
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,D_=`#define TOON
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <gradientmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_toon_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_toon_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,N_=`uniform float size;
uniform float scale;
#include <common>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
#ifdef USE_POINTS_UV
	varying vec2 vUv;
	uniform mat3 uvTransform;
#endif
void main() {
	#ifdef USE_POINTS_UV
		vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	#endif
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	gl_PointSize = size;
	#ifdef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) gl_PointSize *= ( scale / - mvPosition.z );
	#endif
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <fog_vertex>
}`,U_=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <color_pars_fragment>
#include <map_particle_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_particle_fragment>
	#include <color_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,F_=`#include <common>
#include <batching_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <shadowmap_pars_vertex>
void main() {
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,O_=`uniform vec3 color;
uniform float opacity;
#include <common>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <logdepthbuf_pars_fragment>
#include <shadowmap_pars_fragment>
#include <shadowmask_pars_fragment>
void main() {
	#include <logdepthbuf_fragment>
	gl_FragColor = vec4( color, opacity * ( 1.0 - getShadowMask() ) );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,B_=`uniform float rotation;
uniform vec2 center;
#include <common>
#include <uv_pars_vertex>
#include <fog_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	vec4 mvPosition = modelViewMatrix[ 3 ];
	vec2 scale = vec2( length( modelMatrix[ 0 ].xyz ), length( modelMatrix[ 1 ].xyz ) );
	#ifndef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) scale *= - mvPosition.z;
	#endif
	vec2 alignedPosition = ( position.xy - ( center - vec2( 0.5 ) ) ) * scale;
	vec2 rotatedPosition;
	rotatedPosition.x = cos( rotation ) * alignedPosition.x - sin( rotation ) * alignedPosition.y;
	rotatedPosition.y = sin( rotation ) * alignedPosition.x + cos( rotation ) * alignedPosition.y;
	mvPosition.xy += rotatedPosition;
	gl_Position = projectionMatrix * mvPosition;
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,k_=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,ge={alphahash_fragment:ag,alphahash_pars_fragment:lg,alphamap_fragment:cg,alphamap_pars_fragment:hg,alphatest_fragment:ug,alphatest_pars_fragment:fg,aomap_fragment:dg,aomap_pars_fragment:pg,batching_pars_vertex:mg,batching_vertex:gg,begin_vertex:_g,beginnormal_vertex:xg,bsdfs:yg,iridescence_fragment:vg,bumpmap_pars_fragment:Mg,clipping_planes_fragment:Sg,clipping_planes_pars_fragment:bg,clipping_planes_pars_vertex:wg,clipping_planes_vertex:Tg,color_fragment:Eg,color_pars_fragment:Ag,color_pars_vertex:Rg,color_vertex:Cg,common:Pg,defaultnormal_vertex:Ig,displacementmap_pars_vertex:Lg,displacementmap_vertex:Dg,emissivemap_fragment:Ng,emissivemap_pars_fragment:Ug,colorspace_fragment:Fg,colorspace_pars_fragment:Og,envmap_fragment:Bg,envmap_common_pars_fragment:kg,envmap_pars_fragment:zg,envmap_pars_vertex:Hg,envmap_physical_pars_fragment:Qg,envmap_vertex:Gg,fog_vertex:Vg,fog_pars_vertex:Wg,fog_fragment:Xg,fog_pars_fragment:qg,gradientmap_pars_fragment:Yg,lightmap_pars_fragment:$g,lights_lambert_fragment:Zg,lights_lambert_pars_fragment:Jg,lights_pars_begin:Kg,lights_toon_fragment:jg,lights_toon_pars_fragment:t0,lights_phong_fragment:e0,lights_phong_pars_fragment:n0,lights_physical_fragment:i0,lights_physical_pars_fragment:s0,lights_fragment_begin:r0,lights_fragment_maps:o0,lights_fragment_end:a0,lightprobes_pars_fragment:l0,logdepthbuf_fragment:c0,logdepthbuf_pars_fragment:h0,logdepthbuf_pars_vertex:u0,logdepthbuf_vertex:f0,map_fragment:d0,map_pars_fragment:p0,map_particle_fragment:m0,map_particle_pars_fragment:g0,metalnessmap_fragment:_0,metalnessmap_pars_fragment:x0,morphinstance_vertex:y0,morphcolor_vertex:v0,morphnormal_vertex:M0,morphtarget_pars_vertex:S0,morphtarget_vertex:b0,normal_fragment_begin:w0,normal_fragment_maps:T0,normal_pars_fragment:E0,normal_pars_vertex:A0,normal_vertex:R0,normalmap_pars_fragment:C0,clearcoat_normal_fragment_begin:P0,clearcoat_normal_fragment_maps:I0,clearcoat_pars_fragment:L0,iridescence_pars_fragment:D0,opaque_fragment:N0,packing:U0,premultiplied_alpha_fragment:F0,project_vertex:O0,dithering_fragment:B0,dithering_pars_fragment:k0,roughnessmap_fragment:z0,roughnessmap_pars_fragment:H0,shadowmap_pars_fragment:G0,shadowmap_pars_vertex:V0,shadowmap_vertex:W0,shadowmask_pars_fragment:X0,skinbase_vertex:q0,skinning_pars_vertex:Y0,skinning_vertex:$0,skinnormal_vertex:Z0,specularmap_fragment:J0,specularmap_pars_fragment:K0,tonemapping_fragment:Q0,tonemapping_pars_fragment:j0,transmission_fragment:t_,transmission_pars_fragment:e_,uv_pars_fragment:n_,uv_pars_vertex:i_,uv_vertex:s_,worldpos_vertex:r_,background_vert:o_,background_frag:a_,backgroundCube_vert:l_,backgroundCube_frag:c_,cube_vert:h_,cube_frag:u_,depth_vert:f_,depth_frag:d_,distance_vert:p_,distance_frag:m_,equirect_vert:g_,equirect_frag:__,linedashed_vert:x_,linedashed_frag:y_,meshbasic_vert:v_,meshbasic_frag:M_,meshlambert_vert:S_,meshlambert_frag:b_,meshmatcap_vert:w_,meshmatcap_frag:T_,meshnormal_vert:E_,meshnormal_frag:A_,meshphong_vert:R_,meshphong_frag:C_,meshphysical_vert:P_,meshphysical_frag:I_,meshtoon_vert:L_,meshtoon_frag:D_,points_vert:N_,points_frag:U_,shadow_vert:F_,shadow_frag:O_,sprite_vert:B_,sprite_frag:k_},Dt={common:{diffuse:{value:new ce(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new oe},alphaMap:{value:null},alphaMapTransform:{value:new oe},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new oe}},envmap:{envMap:{value:null},envMapRotation:{value:new oe},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new oe}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new oe}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new oe},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new oe},normalScale:{value:new xt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new oe},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new oe}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new oe}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new oe}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new ce(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},sunLights:{value:[],properties:{direction:{},color:{}}},sunLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},sunShadowMatrix:{value:[]},sunShadowCascade:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:[]},probesMin:{value:[]},probesMax:{value:[]},probesResolution:{value:[]}},points:{diffuse:{value:new ce(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new oe},alphaTest:{value:0},uvTransform:{value:new oe}},sprite:{diffuse:{value:new ce(16777215)},opacity:{value:1},center:{value:new xt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new oe},alphaMap:{value:null},alphaMapTransform:{value:new oe},alphaTest:{value:0}}},pi={basic:{uniforms:gn([Dt.common,Dt.specularmap,Dt.envmap,Dt.aomap,Dt.lightmap,Dt.fog]),vertexShader:ge.meshbasic_vert,fragmentShader:ge.meshbasic_frag},lambert:{uniforms:gn([Dt.common,Dt.specularmap,Dt.envmap,Dt.aomap,Dt.lightmap,Dt.emissivemap,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,Dt.fog,Dt.lights,{emissive:{value:new ce(0)},envMapIntensity:{value:1}}]),vertexShader:ge.meshlambert_vert,fragmentShader:ge.meshlambert_frag},phong:{uniforms:gn([Dt.common,Dt.specularmap,Dt.envmap,Dt.aomap,Dt.lightmap,Dt.emissivemap,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,Dt.fog,Dt.lights,{emissive:{value:new ce(0)},specular:{value:new ce(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:ge.meshphong_vert,fragmentShader:ge.meshphong_frag},standard:{uniforms:gn([Dt.common,Dt.envmap,Dt.aomap,Dt.lightmap,Dt.emissivemap,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,Dt.roughnessmap,Dt.metalnessmap,Dt.fog,Dt.lights,{emissive:{value:new ce(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:ge.meshphysical_vert,fragmentShader:ge.meshphysical_frag},toon:{uniforms:gn([Dt.common,Dt.aomap,Dt.lightmap,Dt.emissivemap,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,Dt.gradientmap,Dt.fog,Dt.lights,{emissive:{value:new ce(0)}}]),vertexShader:ge.meshtoon_vert,fragmentShader:ge.meshtoon_frag},matcap:{uniforms:gn([Dt.common,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,Dt.fog,{matcap:{value:null}}]),vertexShader:ge.meshmatcap_vert,fragmentShader:ge.meshmatcap_frag},points:{uniforms:gn([Dt.points,Dt.fog]),vertexShader:ge.points_vert,fragmentShader:ge.points_frag},dashed:{uniforms:gn([Dt.common,Dt.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:ge.linedashed_vert,fragmentShader:ge.linedashed_frag},depth:{uniforms:gn([Dt.common,Dt.displacementmap]),vertexShader:ge.depth_vert,fragmentShader:ge.depth_frag},normal:{uniforms:gn([Dt.common,Dt.bumpmap,Dt.normalmap,Dt.displacementmap,{opacity:{value:1}}]),vertexShader:ge.meshnormal_vert,fragmentShader:ge.meshnormal_frag},sprite:{uniforms:gn([Dt.sprite,Dt.fog]),vertexShader:ge.sprite_vert,fragmentShader:ge.sprite_frag},background:{uniforms:{uvTransform:{value:new oe},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:ge.background_vert,fragmentShader:ge.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new oe}},vertexShader:ge.backgroundCube_vert,fragmentShader:ge.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:ge.cube_vert,fragmentShader:ge.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:ge.equirect_vert,fragmentShader:ge.equirect_frag},distance:{uniforms:gn([Dt.common,Dt.displacementmap,{referencePosition:{value:new W},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:ge.distance_vert,fragmentShader:ge.distance_frag},shadow:{uniforms:gn([Dt.lights,Dt.fog,{color:{value:new ce(0)},opacity:{value:1}}]),vertexShader:ge.shadow_vert,fragmentShader:ge.shadow_frag}};pi.physical={uniforms:gn([pi.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new oe},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new oe},clearcoatNormalScale:{value:new xt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new oe},diffuseRoughness:{value:0},diffuseRoughnessMap:{value:null},diffuseRoughnessMapTransform:{value:new oe},dispersion:{value:0},retroreflectivity:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new oe},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new oe},sheen:{value:0},sheenColor:{value:new ce(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new oe},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new oe},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new oe},transmissionSamplerSize:{value:new xt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new oe},attenuationDistance:{value:0},attenuationColor:{value:new ce(0)},specularColor:{value:new ce(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new oe},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new oe},anisotropyVector:{value:new xt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new oe}}]),vertexShader:ge.meshphysical_vert,fragmentShader:ge.meshphysical_frag};var Yl={r:0,b:0,g:0},z_=new De,Od=new oe;Od.set(-1,0,0,0,1,0,0,0,1);function H_(n,t,e,i,s,r){let o=new ce(0),a=s===!0?0:1,l,c,h=null,f=0,u=null;function d(x){let w=x.isScene===!0?x.background:null;if(w&&w.isTexture){let M=x.backgroundBlurriness>0;w=t.get(w,M)}return w}function _(x){let w=!1,M=d(x);M===null?m(o,a):M&&M.isColor&&(m(M,1),w=!0);let C=n.xr.getEnvironmentBlendMode();C==="additive"?e.buffers.color.setClear(0,0,0,1,r):C==="alpha-blend"&&e.buffers.color.setClear(0,0,0,0,r),(n.autoClear||w)&&(e.buffers.depth.setTest(!0),e.buffers.depth.setMask(!0),e.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function S(x,w){let M=d(w);M&&M.isCubeTexture?(c===void 0&&(c=new Ae(new $n(1,1,1),new hi({name:"BackgroundCubeMaterial",uniforms:As(pi.backgroundCube.uniforms),vertexShader:pi.backgroundCube.vertexShader,fragmentShader:pi.backgroundCube.fragmentShader,side:ln,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),c.geometry.deleteAttribute("uv"),c.onBeforeRender=function(C,T,p){this.matrixWorld.copyPosition(p.matrixWorld)},Object.defineProperty(c.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(c)),c.material.uniforms.envMap.value=M,c.material.uniforms.backgroundBlurriness.value=w.backgroundBlurriness,c.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,c.material.uniforms.backgroundRotation.value.setFromMatrix4(z_.makeRotationFromEuler(w.backgroundRotation)).transpose(),M.isRenderTargetTexture===!1&&c.material.uniforms.backgroundRotation.value.premultiply(Od),c.material.toneMapped=be.getTransfer(M.colorSpace)!==Le,(h!==M||f!==M.version||u!==n.toneMapping)&&(c.material.needsUpdate=!0,h=M,f=M.version,u=n.toneMapping),c.layers.enableAll(),x.unshift(c,c.geometry,c.material,0,0,null)):M&&M.isTexture&&(l===void 0&&(l=new Ae(new Ki(2,2),new hi({name:"BackgroundMaterial",uniforms:As(pi.background.uniforms),vertexShader:pi.background.vertexShader,fragmentShader:pi.background.fragmentShader,side:es,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),Object.defineProperty(l.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(l)),l.material.uniforms.t2D.value=M,l.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,l.material.toneMapped=be.getTransfer(M.colorSpace)!==Le,M.matrixAutoUpdate===!0&&M.updateMatrix(),l.material.uniforms.uvTransform.value.copy(M.matrix),(h!==M||f!==M.version||u!==n.toneMapping)&&(l.material.needsUpdate=!0,h=M,f=M.version,u=n.toneMapping),l.layers.enableAll(),x.unshift(l,l.geometry,l.material,0,0,null))}function m(x,w){x.getRGB(Yl,Wh(n)),e.buffers.color.setClear(Yl.r,Yl.g,Yl.b,w,r)}function g(){c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0),l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0)}return{getClearColor:function(){return o},setClearColor:function(x,w=1){o.set(x),a=w,m(o,a)},getClearAlpha:function(){return a},setClearAlpha:function(x){a=x,m(o,a)},render:_,addToRenderList:S,dispose:g}}function G_(n,t){let e=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},s=u(null),r=s,o=!1;function a(R,O,H,N,D){let U=!1,I=f(R,N,H,O);r!==I&&(r=I,c(r.object)),U=d(R,N,H,D),U&&_(R,N,H,D),D!==null&&t.update(D,n.ELEMENT_ARRAY_BUFFER),(U||o)&&(o=!1,M(R,O,H,N),D!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,t.get(D).buffer))}function l(){return n.createVertexArray()}function c(R){return n.bindVertexArray(R)}function h(R){return n.deleteVertexArray(R)}function f(R,O,H,N){let D=N.wireframe===!0,U=i[O.id];U===void 0&&(U={},i[O.id]=U);let I=R.isInstancedMesh===!0?R.id:0,k=U[I];k===void 0&&(k={},U[I]=k);let V=k[H.id];V===void 0&&(V={},k[H.id]=V);let K=V[D];return K===void 0&&(K=u(l()),V[D]=K),K}function u(R){let O=[],H=[],N=[];for(let D=0;D<e;D++)O[D]=0,H[D]=0,N[D]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:O,enabledAttributes:H,attributeDivisors:N,object:R,attributes:{},index:null}}function d(R,O,H,N){let D=r.attributes,U=O.attributes,I=0,k=H.getAttributes();for(let V in k)if(k[V].location>=0){let at=D[V],_t=U[V];if(_t===void 0&&(V==="instanceMatrix"&&R.instanceMatrix&&(_t=R.instanceMatrix),V==="instanceColor"&&R.instanceColor&&(_t=R.instanceColor)),at===void 0||at.attribute!==_t||_t&&at.data!==_t.data)return!0;I++}return r.attributesNum!==I||r.index!==N}function _(R,O,H,N){let D={},U=O.attributes,I=0,k=H.getAttributes();for(let V in k)if(k[V].location>=0){let at=U[V];at===void 0&&(V==="instanceMatrix"&&R.instanceMatrix&&(at=R.instanceMatrix),V==="instanceColor"&&R.instanceColor&&(at=R.instanceColor));let _t={};_t.attribute=at,at&&at.data&&(_t.data=at.data),D[V]=_t,I++}r.attributes=D,r.attributesNum=I,r.index=N}function S(){let R=r.newAttributes;for(let O=0,H=R.length;O<H;O++)R[O]=0}function m(R){g(R,0)}function g(R,O){let H=r.newAttributes,N=r.enabledAttributes,D=r.attributeDivisors;H[R]=1,N[R]===0&&(n.enableVertexAttribArray(R),N[R]=1),D[R]!==O&&(n.vertexAttribDivisor(R,O),D[R]=O)}function x(){let R=r.newAttributes,O=r.enabledAttributes;for(let H=0,N=O.length;H<N;H++)O[H]!==R[H]&&(n.disableVertexAttribArray(H),O[H]=0)}function w(R,O,H,N,D,U,I){I===!0?n.vertexAttribIPointer(R,O,H,D,U):n.vertexAttribPointer(R,O,H,N,D,U)}function M(R,O,H,N){S();let D=N.attributes,U=H.getAttributes(),I=O.defaultAttributeValues;for(let k in U){let V=U[k];if(V.location>=0){let K=D[k];if(K===void 0&&(k==="instanceMatrix"&&R.instanceMatrix&&(K=R.instanceMatrix),k==="instanceColor"&&R.instanceColor&&(K=R.instanceColor)),K!==void 0){let at=K.normalized,_t=K.itemSize,Nt=t.get(K);if(Nt===void 0)continue;let j=Nt.buffer,wt=Nt.type,It=Nt.bytesPerElement,Vt=wt===n.INT||wt===n.UNSIGNED_INT||K.gpuType===hl;if(K.isInterleavedBufferAttribute){let Et=K.data,Ot=Et.isInterleavedBuffer===!0?Et.stride:Et.itemSize,xe=K.offset;if(Et.isInstancedInterleavedBuffer||Et.isInstancedBufferAttribute){for(let $t=0;$t<V.locationSize;$t++)g(V.location+$t,Et.meshPerAttribute);R.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=Et.meshPerAttribute*Et.count)}else for(let $t=0;$t<V.locationSize;$t++)m(V.location+$t);n.bindBuffer(n.ARRAY_BUFFER,j);for(let $t=0;$t<V.locationSize;$t++)w(V.location+$t,_t/V.locationSize,wt,at,Ot*It,(xe+_t/V.locationSize*$t)*It,Vt)}else{if(K.isInstancedBufferAttribute){for(let Et=0;Et<V.locationSize;Et++)g(V.location+Et,K.meshPerAttribute);R.isInstancedMesh!==!0&&N._maxInstanceCount===void 0&&(N._maxInstanceCount=K.meshPerAttribute*K.count)}else for(let Et=0;Et<V.locationSize;Et++)m(V.location+Et);n.bindBuffer(n.ARRAY_BUFFER,j);for(let Et=0;Et<V.locationSize;Et++)w(V.location+Et,_t/V.locationSize,wt,at,_t*It,_t/V.locationSize*Et*It,Vt)}}else if(I!==void 0){let at=I[k];if(at!==void 0)switch(at.length){case 2:n.vertexAttrib2fv(V.location,at);break;case 3:n.vertexAttrib3fv(V.location,at);break;case 4:n.vertexAttrib4fv(V.location,at);break;default:n.vertexAttrib1fv(V.location,at)}}}}x()}function C(){A();for(let R in i){let O=i[R];for(let H in O){let N=O[H];for(let D in N){let U=N[D];for(let I in U)h(U[I].object),delete U[I];delete N[D]}}delete i[R]}}function T(R){if(i[R.id]===void 0)return;let O=i[R.id];for(let H in O){let N=O[H];for(let D in N){let U=N[D];for(let I in U)h(U[I].object),delete U[I];delete N[D]}}delete i[R.id]}function p(R){for(let O in i){let H=i[O];for(let N in H){let D=H[N];if(D[R.id]===void 0)continue;let U=D[R.id];for(let I in U)h(U[I].object),delete U[I];delete D[R.id]}}}function v(R){for(let O in i){let H=i[O],N=R.isInstancedMesh===!0?R.id:0,D=H[N];if(D!==void 0){for(let U in D){let I=D[U];for(let k in I)h(I[k].object),delete I[k];delete D[U]}delete H[N],Object.keys(H).length===0&&delete i[O]}}}function A(){E(),o=!0,r!==s&&(r=s,c(r.object))}function E(){s.geometry=null,s.program=null,s.wireframe=!1}return{setup:a,reset:A,resetDefaultState:E,dispose:C,releaseStatesOfGeometry:T,releaseStatesOfObject:v,releaseStatesOfProgram:p,initAttributes:S,enableAttribute:m,disableUnusedAttributes:x}}function V_(n,t,e){let i;function s(l){i=l}function r(l,c){n.drawArrays(i,l,c),e.update(c,i,1)}function o(l,c,h){h!==0&&(n.drawArraysInstanced(i,l,c,h),e.update(c,i,h))}function a(l,c,h){if(h===0)return;t.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,l,0,c,0,h);let u=0;for(let d=0;d<h;d++)u+=c[d];e.update(u,i,1)}this.setMode=s,this.render=r,this.renderInstances=o,this.renderMultiDraw=a}function W_(n,t,e,i){let s;function r(){if(s!==void 0)return s;if(t.has("EXT_texture_filter_anisotropic")===!0){let p=t.get("EXT_texture_filter_anisotropic");s=n.getParameter(p.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else s=0;return s}function o(p){return!(p!==Kn&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(p){let v=p===Jn&&(t.has("EXT_color_buffer_half_float")||t.has("EXT_color_buffer_float"));return!(p!==wn&&p!==zn&&!v&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE))}function l(p){if(p==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";p="mediump"}return p==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let c=e.precision!==void 0?e.precision:"highp",h=l(c);h!==c&&(jt("WebGLRenderer:",c,"not supported, using",h,"instead."),c=h);let f=e.reversedDepthBuffer===!0&&t.has("EXT_clip_control"),u=e.logarithmicDepthBuffer===!0&&f===!1;e.reversedDepthBuffer===!0&&f===!1&&jt("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer."),e.logarithmicDepthBuffer===!0&&f===!0&&jt("WebGLRenderer: Logarithmic depth buffer is ignored when reversed depth buffer is enabled.");let d=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),_=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),S=n.getParameter(n.MAX_TEXTURE_SIZE),m=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),g=n.getParameter(n.MAX_VERTEX_ATTRIBS),x=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),w=n.getParameter(n.MAX_VARYING_VECTORS),M=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),C=n.getParameter(n.MAX_SAMPLES),T=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:r,getMaxPrecision:l,textureFormatReadable:o,textureTypeReadable:a,precision:c,logarithmicDepthBuffer:u,reversedDepthBuffer:f,maxTextures:d,maxVertexTextures:_,maxTextureSize:S,maxCubemapSize:m,maxAttributes:g,maxVertexUniforms:x,maxVaryings:w,maxFragmentUniforms:M,maxSamples:C,samples:T}}function X_(n){let t=this,e=null,i=0,s=!1,r=!1,o=new An,a=new oe,l={value:null,needsUpdate:!1};this.uniform=l,this.numPlanes=0,this.numIntersection=0,this.init=function(f,u){let d=f.length!==0||u||i!==0||s;return s=u,i=f.length,d},this.beginShadows=function(){r=!0,h(null)},this.endShadows=function(){r=!1},this.setGlobalState=function(f,u){e=h(f,u,0)},this.setState=function(f,u,d){let _=f.clippingPlanes,S=f.clipIntersection,m=f.clipShadows,g=n.get(f);if(!s||_===null||_.length===0||r&&!m)r?h(null):c();else{let x=r?0:i,w=x*4,M=g.clippingState||null;l.value=M,M=h(_,u,w,d);for(let C=0;C!==w;++C)M[C]=e[C];g.clippingState=M,this.numIntersection=S?this.numPlanes:0,this.numPlanes+=x}};function c(){l.value!==e&&(l.value=e,l.needsUpdate=i>0),t.numPlanes=i,t.numIntersection=0}function h(f,u,d,_){let S=f!==null?f.length:0,m=null;if(S!==0){if(m=l.value,_!==!0||m===null){let g=d+S*4,x=u.matrixWorldInverse;a.getNormalMatrix(x),(m===null||m.length<g)&&(m=new Float32Array(g));for(let w=0,M=d;w!==S;++w,M+=4)o.copy(f[w]).applyMatrix4(x,a),o.normal.toArray(m,M),m[M+3]=o.constant}l.value=m,l.needsUpdate=!0}return t.numPlanes=S,t.numIntersection=0,m}}var Do=class extends Rn{constructor(t=1,e={}){super(t,t,e),this.isWebGLCubeRenderTarget=!0;let i={width:t,height:t,depth:1},s=[i,i,i,i,i,i];this.texture=new Zr(s),this._setTextureOptions(e),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(t,e){this.texture.type=e.type,this.texture.colorSpace=e.colorSpace,this.texture.generateMipmaps=e.generateMipmaps,this.texture.minFilter=e.minFilter,this.texture.magFilter=e.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

				varying vec3 vWorldDirection;

				vec3 transformDirection( in vec3 dir, in mat4 matrix ) {

					return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );

				}

				void main() {

					vWorldDirection = transformDirection( position, modelMatrix );

					#include <begin_vertex>
					#include <project_vertex>

				}
			`,fragmentShader:`

				uniform sampler2D tEquirect;

				varying vec3 vWorldDirection;

				#include <common>

				void main() {

					vec3 direction = normalize( vWorldDirection );

					vec2 sampleUV = equirectUv( direction );

					gl_FragColor = texture2D( tEquirect, sampleUV );

				}
			`},s=new $n(5,5,5),r=new hi({name:"CubemapFromEquirect",uniforms:As(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:ln,blending:bs});r.uniforms.tEquirect.value=e;let o=new Ae(s,r),a=e.minFilter;return e.minFilter===Pi&&(e.minFilter=yn),new cr(1,10,this).update(t,o),e.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(t,e=!0,i=!0,s=!0){let r=t.getRenderTarget();for(let o=0;o<6;o++)t.setRenderTarget(this,o),t.clear(e,i,s);t.setRenderTarget(r)}},md=256,q_=3,Y_=20,Bd=256,kd=16,$_=3,Z_=new W,J_=new ce,gr=class n{constructor(t){this._renderer=t,this._cubeSize=0,this._sourceTarget=null,this._cubeCamera=new cr(1,10,null),this._boxMesh=new Ae(new $n(5,5,5),null),this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null,this._integrationMaterial=null}fromScene(t,e=0,i=.1,s=100,r={}){let{size:o=256,position:a=Z_}=r,l=this._renderer;this._setSize(o);let c=this._allocateTarget(),h=this._getSourceTarget(!0);e>0&&(h.texture.mipmapsAutoUpdate=!1);let f=l.autoClear,u=l.autoClearColor,d=l.autoClearDepth,_=l.autoClearStencil,S=t.background;l.autoClear=!0,l.autoClearColor=!0,l.autoClearDepth=!0,l.autoClearStencil=!0,S===null&&(t.background=l.getClearColor(J_));let m=new cr(i,s,h);return m.position.copy(a),m.update(l,t),l.autoClear=f,l.autoClearColor=u,l.autoClearDepth=d,l.autoClearStencil=_,t.background=S,e>0&&(h.texture.mipmapsAutoUpdate=!0,this._blur(c,e)),this._applyPMREM(c),c}fromEquirectangular(t,e=null){return this._fromTexture(t,e)}fromCubemap(t,e=null){return this._fromTexture(t,e)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=xd(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=_d(),this._compileMaterial(this._equirectMaterial))}dispose(){this._sourceTarget!==null&&this._sourceTarget.dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._integrationMaterial!==null&&this._integrationMaterial.dispose(),this._boxMesh.geometry.dispose()}static lodToRoughness(t,e){return e>0?1-Math.sqrt(1-t/e):0}_setSize(t){this._cubeSize=Math.max(md,od(t))}_fromTexture(t,e){t.mapping===Ts||t.mapping===fr?this._setSize(t.image.length===0?md:t.image[0].width||t.image[0].image.width):this._setSize(t.image.width/4);let i=e||this._allocateTarget();return this._textureToCubemap(t),this._applyPMREM(i),i}_allocateTarget(){let t=this._cubeSize,e=gd(t,!1,!1),i=Math.log2(t)-q_;for(let s=0;s<=i;s++)e.texture.mipmaps.push({width:t>>s,height:t>>s});return e.texture.name="PMREM",e.texture.isPMREMTexture=!0,e}_getSourceTarget(t=!1){let e=this._cubeSize,i=this._sourceTarget;return(i===null||i.width!==e||t&&i.depthBuffer===!1)&&(i!==null&&i.dispose(),this._sourceTarget=gd(e,!0,t)),this._sourceTarget}_compileMaterial(t){this._boxMesh.material=t,this._renderer.compile(this._boxMesh,this._cubeCamera.children[0])}_renderCube(t,e,i){let s=this._boxMesh,r=this._cubeCamera;s.material=i,r.renderTarget=t,r.activeMipmapLevel=e;let o=t.width>>e;t.viewport.set(0,0,o,o),r.update(this._renderer,s),t.viewport.set(0,0,t.width,t.height)}_textureToCubemap(t){let e;t.mapping===Ts||t.mapping===fr?(this._cubemapMaterial===null&&(this._cubemapMaterial=xd()),e=this._cubemapMaterial,e.uniforms.flipEnvMap.value=t.isRenderTargetTexture===!1?-1:1):(this._equirectMaterial===null&&(this._equirectMaterial=_d()),e=this._equirectMaterial),e.uniforms.envMap.value=t,this._renderCube(this._getSourceTarget(),0,e)}_applyPMREM(t){this._ggxMaterial===null&&(this._ggxMaterial=K_(),this._integrationMaterial=Q_());let e=this._cubeSize,i=t.texture.mipmaps.length-1,s=this._ggxMaterial.uniforms;s.envMap.value=this._sourceTarget.texture;let r=this._integrationMaterial.uniforms;r.envMap.value=this._sourceTarget.texture,r.sourceLod.value=Math.log2(e/kd);for(let o=0;o<=i;o++){let a=n.lodToRoughness(o,i);if(o>i-$_)r.roughness.value=a,this._renderCube(t,o,this._integrationMaterial);else{let l=a>0?Math.log2(e)+.5*Math.log2(6/(Bd*Math.pow(a,4)))+.5:0;s.roughness.value=a,s.lodBias.value=l,this._renderCube(t,o,this._ggxMaterial)}}}_blur(t,e){this._blurMaterial===null&&(this._blurMaterial=j_());let i=this._blurMaterial,s=i.uniforms,r=this._sourceTarget;s.sigma.value=Math.min(e,Math.PI)/Math.SQRT2,s.envMap.value=r.texture,this._renderCube(t,0,i),s.envMap.value=t.texture,this._renderCube(r,0,i)}};function gd(n,t,e){return new Do(n,{minFilter:Pi,generateMipmaps:t,type:Jn,colorSpace:zr,depthBuffer:e})}function No(n,t,e){return new hi({name:n,uniforms:t,vertexShader:ge.cube_vert,fragmentShader:e,side:ln,blending:bs,depthTest:!1,depthWrite:!1})}function K_(){return No("PMREMGGXConvolution",{envMap:{value:null},roughness:{value:0},lodBias:{value:0}},`

		#define GGX_SAMPLES ${Bd}u

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float roughness;
		uniform float lodBias;

		#include <common>

		// Van der Corput radical inverse
		float radicalInverse_VdC( uint bits ) {

			bits = ( bits << 16u ) | ( bits >> 16u );
			bits = ( ( bits & 0x55555555u ) << 1u ) | ( ( bits & 0xAAAAAAAAu ) >> 1u );
			bits = ( ( bits & 0x33333333u ) << 2u ) | ( ( bits & 0xCCCCCCCCu ) >> 2u );
			bits = ( ( bits & 0x0F0F0F0Fu ) << 4u ) | ( ( bits & 0xF0F0F0F0u ) >> 4u );
			bits = ( ( bits & 0x00FF00FFu ) << 8u ) | ( ( bits & 0xFF00FF00u ) >> 8u );
			return float( bits ) * 2.3283064365386963e-10; // / 0x100000000

		}

		// Hammersley sequence
		vec2 hammersley( uint i, uint N ) {

			return vec2( float( i ) / float( N ), radicalInverse_VdC( i ) );

		}

		void main() {

			vec3 N = normalize( vWorldDirection );

			// For very low roughness, just sample the environment directly
			if ( roughness < 0.001 ) {

				gl_FragColor = vec4( textureLod( envMap, N, 0.0 ).rgb, 1.0 );
				return;

			}

			float alpha = roughness * roughness;
			float alpha2 = alpha * alpha;

			// Tangent space basis for VNDF sampling
			vec3 up = abs( N.z ) < 0.999 ? vec3( 0.0, 0.0, 1.0 ) : vec3( 1.0, 0.0, 0.0 );
			vec3 tangent = normalize( cross( up, N ) );
			vec3 bitangent = cross( N, tangent );

			vec3 prefilteredColor = vec3( 0.0 );
			float totalWeight = 0.0;

			for ( uint i = 0u; i < GGX_SAMPLES; i ++ ) {

				vec2 Xi = hammersley( i, GGX_SAMPLES );

				// With V = N, sample the reflected direction directly.
				float invQ = 1.0 / ( 1.0 - Xi.x + alpha2 * Xi.x );
				float NdotL = ( 1.0 - Xi.x - alpha2 * Xi.x ) * invQ;

				if ( NdotL > 0.0 ) {

					float phi = 2.0 * PI * Xi.y;
					float sinTheta = 2.0 * alpha * sqrt( Xi.x * ( 1.0 - Xi.x ) ) * invQ;
					vec3 L = N * NdotL + ( tangent * cos( phi ) + bitangent * sin( phi ) ) * sinTheta;

					// Match the source mip to the sample's solid angle. The terms
					// independent of the sample are precomputed in lodBias.
					float d = alpha2 * invQ;
					float lod = max( log2( d ) + lodBias, 0.0 );

					// Weight by NdotL for the split-sum approximation
					prefilteredColor += textureLod( envMap, L, lod ).rgb * NdotL;
					totalWeight += NdotL;

				}

			}

			gl_FragColor = vec4( prefilteredColor / totalWeight, 1.0 );

		}
	`)}function Q_(){return No("PMREMGGXIntegration",{envMap:{value:null},roughness:{value:0},sourceLod:{value:0},sourceSize:{value:kd}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float roughness;
		uniform float sourceLod;
		uniform int sourceSize;

		void main() {

			vec3 N = normalize( vWorldDirection );

			float alpha = roughness * roughness;
			float alpha2 = alpha * alpha;

			float texelSize = 2.0 / float( sourceSize );

			vec3 prefilteredColor = vec3( 0.0 );
			float totalWeight = 0.0;

			// Pair opposite texels: only the one in N's hemisphere contributes.
			for ( int face = 0; face < 3; face ++ ) {

				for ( int y = 0; y < sourceSize; y ++ ) {

					for ( int x = 0; x < sourceSize; x ++ ) {

						vec2 uv = ( vec2( x, y ) + 0.5 ) * texelSize - 1.0;
						vec3 texelDirection = face == 0 ? vec3( 1.0, uv ) : ( face == 1 ? vec3( uv.x, 1.0, uv.y ) : vec3( uv, 1.0 ) );

						float invDistance = inversesqrt( 1.0 + dot( uv, uv ) );
						float NdotL = dot( N, texelDirection );
						texelDirection *= NdotL < 0.0 ? - 1.0 : 1.0;
						NdotL = abs( NdotL ) * invDistance;

						// With V = N, NdotH squared is ( 1 + NdotL ) / 2. Common factors
						// in the GGX distribution and texel solid angle cancel when normalized.
						float d = 1.0 + alpha2 + ( alpha2 - 1.0 ) * NdotL;
						float weight = NdotL * invDistance * invDistance * invDistance / ( d * d );

						prefilteredColor += textureLod( envMap, texelDirection, sourceLod ).rgb * weight;
						totalWeight += weight;

					}

				}

			}

			gl_FragColor = vec4( prefilteredColor / totalWeight, 1.0 );

		}
	`)}function j_(){return No("PMREMSphericalGaussianBlur",{envMap:{value:null},sigma:{value:0}},`

		#define SAMPLES ${Y_}
		#define GOLDEN_ANGLE 2.39996322973

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float sigma;

		#include <common>

		void main() {

			vec3 outputDirection = normalize( vWorldDirection );

			vec3 up = abs( outputDirection.z ) < 0.999 ? vec3( 0.0, 0.0, 1.0 ) : vec3( 1.0, 0.0, 0.0 );
			vec3 tangent = normalize( cross( up, outputDirection ) );
			vec3 bitangent = cross( outputDirection, tangent );

			// Truncate the kernel at three standard deviations or at the antipode.
			float thetaMax = min( 3.0 * sigma, PI );
			float truncation = 1.0 - exp( - 0.5 * thetaMax * thetaMax / ( sigma * sigma ) );

			vec3 accumColor = vec3( 0.0 );
			float accumWeight = 0.0;

			for ( int i = 0; i < SAMPLES; i ++ ) {

				// Stratified inverse-CDF sampling of the Gaussian, placed on a golden-angle spiral.
				float stratum = ( float( i ) + 0.5 ) / float( SAMPLES );
				float theta = sigma * sqrt( - 2.0 * log( 1.0 - stratum * truncation ) );
				float phi = float( i ) * GOLDEN_ANGLE;

				vec3 offset = cos( phi ) * tangent + sin( phi ) * bitangent;
				vec3 sampleDirection = cos( theta ) * outputDirection + sin( theta ) * offset;

				// Correct the planar sample density to solid angle.
				float weight = sin( theta ) / theta;

				accumColor += weight * textureLod( envMap, sampleDirection, 0.0 ).rgb;
				accumWeight += weight;

			}

			gl_FragColor = vec4( accumColor / accumWeight, 1.0 );

		}
	`)}function _d(){return No("PMREMEquirectangularToCubemap",{envMap:{value:null}},`

		varying vec3 vWorldDirection;

		uniform sampler2D envMap;

		#include <common>

		void main() {

			// Average four subpixel samples to preserve small, bright features.
			vec3 direction = normalize( vWorldDirection );
			vec3 dx = dFdx( direction ) * 0.25;
			vec3 dy = dFdy( direction ) * 0.25;

			vec3 color = textureLod( envMap, equirectUv( normalize( direction - dx - dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction + dx - dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction - dx + dy ) ), 0.0 ).rgb;
			color += textureLod( envMap, equirectUv( normalize( direction + dx + dy ) ), 0.0 ).rgb;
			gl_FragColor = vec4( color * 0.25, 1.0 );

		}
	`)}function xd(){return No("PMREMCubemapToCubemap",{envMap:{value:null},flipEnvMap:{value:-1}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float flipEnvMap;

		void main() {

			gl_FragColor = vec4( textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) ).rgb, 1.0 );

		}
	`)}function tx(n){let t=new WeakMap,e=new WeakMap,i=null;function s(u,d=!1){return u==null?null:d?o(u):r(u)}function r(u){if(u&&u.isTexture){let d=u.mapping;if(d===al||d===ll)if(t.has(u)){let _=t.get(u).texture;return a(_,u.mapping)}else{let _=u.image;if(_&&_.height>0){let S=new Do(_.height);return S.fromEquirectangularTexture(n,u),t.set(u,S),u.addEventListener("dispose",c),a(S.texture,u.mapping)}else return null}}return u}function o(u){if(u&&u.isTexture&&u.isPMREMTexture!==!0){let d=u.mapping,_=d===al||d===ll,S=d===Ts||d===fr;if(_||S){let m=e.get(u),g=m!==void 0?m.texture.pmremVersion:0;if(u.isRenderTargetTexture&&u.pmremVersion!==g)return i===null&&(i=new gr(n)),m=_?i.fromEquirectangular(u,m):i.fromCubemap(u,m),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),m.texture;if(m!==void 0)return m.texture;{let x=u.image;return _&&x&&x.height>0||S&&x&&l(x)?(i===null&&(i=new gr(n)),m=_?i.fromEquirectangular(u):i.fromCubemap(u),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),u.addEventListener("dispose",h),m.texture):null}}}return u}function a(u,d){return d===al?u.mapping=Ts:d===ll&&(u.mapping=fr),u}function l(u){let d=0,_=6;for(let S=0;S<_;S++)u[S]!==void 0&&d++;return d===_}function c(u){let d=u.target;d.removeEventListener("dispose",c);let _=t.get(d);_!==void 0&&(t.delete(d),_.dispose())}function h(u){let d=u.target;d.removeEventListener("dispose",h);let _=e.get(d);_!==void 0&&(e.delete(d),_.dispose())}function f(){t=new WeakMap,e=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:s,dispose:f}}function ex(n){let t={};function e(i){if(t[i]!==void 0)return t[i];let s=n.getExtension(i);return t[i]=s,s}return{has:function(i){return e(i)!==null},init:function(){e("EXT_color_buffer_float"),e("WEBGL_clip_cull_distance"),e("OES_texture_float_linear"),e("EXT_color_buffer_half_float"),e("WEBGL_multisampled_render_to_texture"),e("WEBGL_render_shared_exponent")},get:function(i){let s=e(i);return s===null&&xs("WebGLRenderer: "+i+" extension not supported."),s}}}function nx(n,t,e,i){let s={},r=new WeakMap,o=new FinalizationRegistry(_=>delete s[_]);function a(_){l(_.target)}function l(_){_.index!==null&&t.remove(_.index);for(let m in _.attributes)t.remove(_.attributes[m]);_.removeEventListener("dispose",a),delete s[_.id],o.unregister(_);let S=r.get(_);S&&(t.remove(S),r.delete(_)),i.releaseStatesOfGeometry(_),_.isInstancedBufferGeometry===!0&&delete _._maxInstanceCount,e.memory.geometries--}function c(_,S){return s[S.id]!==void 0||(S.addEventListener("dispose",a),s[S.id]=new WeakRef(S),o.register(S,S.id,S),e.memory.geometries++),S}function h(_){let S=_.attributes;for(let m in S)t.update(S[m],n.ARRAY_BUFFER)}function f(_){let S=_.index,m=_.attributes.position,g=0;if(m===void 0)return;let x=S!==null?S.array.length:m.array.length/3-1,w=m.count>=65535?Xr:Wr,M=new w(Math.ceil(x/3)*6,1),C=M.array;if(S!==null){let p=S.array;g=S.version;for(let v=0,A=0;v<x;v+=3){let E=p[v+0],R=p[v+1],O=p[v+2];C[A++]=E,C[A++]=R,C[A++]=R,C[A++]=O,C[A++]=O,C[A++]=E}}else{g=m.version;for(let p=0,v=0;p<x;p+=3){let A=p+0,E=p+1,R=p+2;C[v++]=A,C[v++]=E,C[v++]=E,C[v++]=R,C[v++]=R,C[v++]=A}}M.version=g;let T=r.get(_);T&&t.remove(T),r.set(_,M)}function u(_){let S=r.get(_);if(S){let m=_.index;m!==null&&S.version<m.version&&f(_)}else f(_);return r.get(_)}function d(){for(let _ in s){let S=s[_].deref();S!==void 0&&l(S)}}return{get:c,update:h,getWireframeAttribute:u,dispose:d}}function ix(n,t,e){let i;function s(f){i=f}let r,o;function a(f){r=f.type,o=f.bytesPerElement}function l(f,u){n.drawElements(i,u,r,f*o),e.update(u,i,1)}function c(f,u,d){d!==0&&(n.drawElementsInstanced(i,u,r,f*o,d),e.update(u,i,d))}function h(f,u,d){if(d===0)return;t.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,u,0,r,f,0,d);let S=0;for(let m=0;m<d;m++)S+=u[m];e.update(S,i,1)}this.setMode=s,this.setIndex=a,this.render=l,this.renderInstances=c,this.renderMultiDraw=h}function sx(n){let t={geometries:0,textures:0},e={frame:0,calls:0,triangles:0,points:0,lines:0};function i(r,o,a){switch(e.calls++,o){case n.TRIANGLES:e.triangles+=a*(r/3);break;case n.LINES:e.lines+=a*(r/2);break;case n.LINE_STRIP:e.lines+=a*(r-1);break;case n.LINE_LOOP:e.lines+=a*r;break;case n.POINTS:e.points+=a*r;break;default:ne("WebGLInfo: Unknown draw mode:",o);break}}function s(){e.calls=0,e.triangles=0,e.points=0,e.lines=0}return{memory:t,render:e,programs:null,autoReset:!0,reset:s,update:i}}function rx(n,t,e){let i=new WeakMap,s=new He;function r(o,a,l){let c=o.morphTargetInfluences,h=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,f=h!==void 0?h.length:0,u=i.get(a);if(u===void 0||u.count!==f){let A=function(){p.dispose(),i.delete(a),a.removeEventListener("dispose",A)};u!==void 0&&u.texture.dispose();let d=a.morphAttributes.position!==void 0,_=a.morphAttributes.normal!==void 0,S=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],g=a.morphAttributes.normal||[],x=a.morphAttributes.color||[],w=0;d===!0&&(w=1),_===!0&&(w=2),S===!0&&(w=3);let M=a.attributes.position.count*w,C=1;M>t.maxTextureSize&&(C=Math.ceil(M/t.maxTextureSize),M=t.maxTextureSize);let T=new Float32Array(M*C*4*f),p=new Vr(T,M,C,f);p.type=zn,p.needsUpdate=!0;let v=w*4;for(let E=0;E<f;E++){let R=m[E],O=g[E],H=x[E],N=M*C*4*E;for(let D=0;D<R.count;D++){let U=D*v;d===!0&&(s.fromBufferAttribute(R,D),T[N+U+0]=s.x,T[N+U+1]=s.y,T[N+U+2]=s.z,T[N+U+3]=0),_===!0&&(s.fromBufferAttribute(O,D),T[N+U+4]=s.x,T[N+U+5]=s.y,T[N+U+6]=s.z,T[N+U+7]=0),S===!0&&(s.fromBufferAttribute(H,D),T[N+U+8]=s.x,T[N+U+9]=s.y,T[N+U+10]=s.z,T[N+U+11]=H.itemSize===4?s.w:1)}}u={count:f,texture:p,size:new xt(M,C)},i.set(a,u),a.addEventListener("dispose",A)}if(o.isInstancedMesh===!0&&o.morphTexture!==null)l.getUniforms().setValue(n,"morphTexture",o.morphTexture,e);else{let d=0;for(let S=0;S<c.length;S++)d+=c[S];let _=a.morphTargetsRelative?1:1-d;l.getUniforms().setValue(n,"morphTargetBaseInfluence",_),l.getUniforms().setValue(n,"morphTargetInfluences",c)}l.getUniforms().setValue(n,"morphTargetsTexture",u.texture,e),l.getUniforms().setValue(n,"morphTargetsTextureSize",u.size)}return{update:r}}function ox(n,t,e,i,s){let r=new WeakMap;function o(c){let h=s.render.frame,f=c.geometry,u=t.get(c,f);if(r.get(u)!==h&&(t.update(u),r.set(u,h)),c.isInstancedMesh&&(c.hasEventListener("dispose",l)===!1&&c.addEventListener("dispose",l),r.get(c)!==h&&(e.update(c.instanceMatrix,n.ARRAY_BUFFER),c.instanceColor!==null&&e.update(c.instanceColor,n.ARRAY_BUFFER),r.set(c,h))),c.isSkinnedMesh){let d=c.skeleton;r.get(d)!==h&&(d.update(),r.set(d,h))}return u}function a(){r=new WeakMap}function l(c){let h=c.target;h.removeEventListener("dispose",l),i.releaseStatesOfObject(h),e.remove(h.instanceMatrix),h.instanceColor!==null&&e.remove(h.instanceColor)}return{update:o,dispose:a}}var ax={[wh]:"LINEAR_TONE_MAPPING",[Th]:"REINHARD_TONE_MAPPING",[Eh]:"CINEON_TONE_MAPPING",[Ah]:"ACES_FILMIC_TONE_MAPPING",[Ch]:"AGX_TONE_MAPPING",[So]:"NEUTRAL_TONE_MAPPING",[Rh]:"CUSTOM_TONE_MAPPING"};function lx(n,t,e,i,s,r){let o=new Rn(t,e,{type:n,depthBuffer:s,stencilBuffer:r,samples:i?4:0,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,resolveDepthBuffer:!1,resolveStencilBuffer:!1}),a=null,l=null,c=null,h=new an;h.setAttribute("position",new Te([-1,3,0,-1,-1,0,3,-1,0],3)),h.setAttribute("uv",new Te([0,2,0,0,2,0],2));let f=new Xa({uniforms:{tDiffuse:{value:null}},vertexShader:`
			precision highp float;

			uniform mat4 modelViewMatrix;
			uniform mat4 projectionMatrix;

			attribute vec3 position;
			attribute vec2 uv;

			varying vec2 vUv;

			void main() {
				vUv = uv;
				gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
			}`,fragmentShader:`
			precision highp float;

			uniform sampler2D tDiffuse;

			varying vec2 vUv;

			#include <tonemapping_pars_fragment>
			#include <colorspace_pars_fragment>

			void main() {
				gl_FragColor = texture2D( tDiffuse, vUv );

				#ifdef LINEAR_TONE_MAPPING
					gl_FragColor.rgb = LinearToneMapping( gl_FragColor.rgb );
				#elif defined( REINHARD_TONE_MAPPING )
					gl_FragColor.rgb = ReinhardToneMapping( gl_FragColor.rgb );
				#elif defined( CINEON_TONE_MAPPING )
					gl_FragColor.rgb = CineonToneMapping( gl_FragColor.rgb );
				#elif defined( ACES_FILMIC_TONE_MAPPING )
					gl_FragColor.rgb = ACESFilmicToneMapping( gl_FragColor.rgb );
				#elif defined( AGX_TONE_MAPPING )
					gl_FragColor.rgb = AgXToneMapping( gl_FragColor.rgb );
				#elif defined( NEUTRAL_TONE_MAPPING )
					gl_FragColor.rgb = NeutralToneMapping( gl_FragColor.rgb );
				#elif defined( CUSTOM_TONE_MAPPING )
					gl_FragColor.rgb = CustomToneMapping( gl_FragColor.rgb );
				#endif

				#ifdef SRGB_TRANSFER
					gl_FragColor = sRGBTransferOETF( gl_FragColor );
				#endif
			}`,depthTest:!1,depthWrite:!1}),u=new Ae(h,f),d=new xo(-1,1,1,-1,0,1),_=null,S=null,m=!1,g,x=null,w=[],M=!1;this.setSize=function(C,T){o.setSize(C,T),a!==null&&a.setSize(C,T),l!==null&&l.setSize(C,T);for(let p=0;p<w.length;p++){let v=w[p];v.setSize&&v.setSize(C,T)}},this.setEffects=function(C){w=C,M=w.length>0&&w[0].isRenderPass===!0;let T=o.width,p=o.height;w.length>0&&a===null&&(a=new Rn(T,p,{type:Jn,depthBuffer:!1,stencilBuffer:!1}),l=new Rn(T,p,{type:Jn,depthBuffer:!1,stencilBuffer:!1}));let v=s===!0&&w.some(A=>A.needsDepthTexture===!0);v!==(o.depthTexture!==null)&&(v===!0&&c===null&&(c=new Ri(T,p),r===!0&&(c.format=Ii,c.type=Es)),o.dispose(),o.depthTexture=v?c:null,o.resolveDepthBuffer=v,o.storeMultisampledDepthBuffer=v);for(let A=0;A<w.length;A++){let E=w[A];E.setSize&&E.setSize(T,p),v&&E.needsDepthTexture===!0&&E.setDepthTexture&&E.setDepthTexture(c)}},this.begin=function(C,T){if(m||C.toneMapping===fi&&w.length===0)return!1;if(x=T,T!==null){let p=T.width,v=T.height;(o.width!==p||o.height!==v)&&this.setSize(p,v)}return M===!1&&C.setRenderTarget(o),g=C.toneMapping,C.toneMapping=fi,!0},this.hasRenderPass=function(){return M},this.end=function(C,T){C.toneMapping=g,m=!0;let p=o,v=a;for(let A=0;A<w.length;A++){let E=w[A];E.enabled!==!1&&(E.render(C,v,p,T),E.needsSwap!==!1&&(p=v,v=v===a?l:a))}if(_!==C.outputColorSpace||S!==C.toneMapping){_=C.outputColorSpace,S=C.toneMapping,f.defines={},be.getTransfer(_)===Le&&(f.defines.SRGB_TRANSFER="");let A=ax[S];A&&(f.defines[A]=""),f.needsUpdate=!0}f.uniforms.tDiffuse.value=p.texture,C.setRenderTarget(x),C.render(u,d),x=null,m=!1},this.isCompositing=function(){return m},this.dispose=function(){o.dispose(),a!==null&&a.dispose(),l!==null&&l.dispose(),h.dispose(),f.dispose()}}var zd=new vn,Hd=new Ri(1,1),Gd=new Jr(1),Vd=new Vr,Wd=new Oa,Xd=new Zr,yd=[],vd=[],Md=new Float32Array(16),Sd=new Float32Array(9),bd=new Float32Array(4);function _r(n,t,e){let i=n[0];if(i<=0||i>0)return n;let s=t*e,r=yd[s];if(r===void 0&&(r=new Float32Array(s),yd[s]=r),t!==0){i.toArray(r,0);for(let o=1,a=0;o!==t;++o)a+=e,n[o].toArray(r,a)}return r}function Ke(n,t){if(n.length!==t.length)return!1;for(let e=0,i=n.length;e<i;e++)if(n[e]!==t[e])return!1;return!0}function Qe(n,t){for(let e=0,i=t.length;e<i;e++)n[e]=t[e]}function Jl(n,t){let e=vd[t];e===void 0&&(e=new Int32Array(t),vd[t]=e);for(let i=0;i!==t;++i)e[i]=n.allocateTextureUnit();return e}function cx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1f(this.addr,t),e[0]=t)}function hx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2f(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ke(e,t))return;n.uniform2fv(this.addr,t),Qe(e,t)}}function ux(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3f(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else if(t.r!==void 0)(e[0]!==t.r||e[1]!==t.g||e[2]!==t.b)&&(n.uniform3f(this.addr,t.r,t.g,t.b),e[0]=t.r,e[1]=t.g,e[2]=t.b);else{if(Ke(e,t))return;n.uniform3fv(this.addr,t),Qe(e,t)}}function fx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4f(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ke(e,t))return;n.uniform4fv(this.addr,t),Qe(e,t)}}function dx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ke(e,t))return;n.uniformMatrix2fv(this.addr,!1,t),Qe(e,t)}else{if(Ke(e,i))return;bd.set(i),n.uniformMatrix2fv(this.addr,!1,bd),Qe(e,i)}}function px(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ke(e,t))return;n.uniformMatrix3fv(this.addr,!1,t),Qe(e,t)}else{if(Ke(e,i))return;Sd.set(i),n.uniformMatrix3fv(this.addr,!1,Sd),Qe(e,i)}}function mx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ke(e,t))return;n.uniformMatrix4fv(this.addr,!1,t),Qe(e,t)}else{if(Ke(e,i))return;Md.set(i),n.uniformMatrix4fv(this.addr,!1,Md),Qe(e,i)}}function gx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1i(this.addr,t),e[0]=t)}function _x(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2i(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ke(e,t))return;n.uniform2iv(this.addr,t),Qe(e,t)}}function xx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3i(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(Ke(e,t))return;n.uniform3iv(this.addr,t),Qe(e,t)}}function yx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4i(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ke(e,t))return;n.uniform4iv(this.addr,t),Qe(e,t)}}function vx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1ui(this.addr,t),e[0]=t)}function Mx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2ui(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ke(e,t))return;n.uniform2uiv(this.addr,t),Qe(e,t)}}function Sx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3ui(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(Ke(e,t))return;n.uniform3uiv(this.addr,t),Qe(e,t)}}function bx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4ui(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ke(e,t))return;n.uniform4uiv(this.addr,t),Qe(e,t)}}function Kl(n){return n.version===0&&(n.compareFunction=kh,n.needsUpdate=!0),n}function wx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_2D_SHADOW?r=Kl(Hd):r=zd,e.setTexture2D(t||r,s)}function Tx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture3D(t||Wd,s)}function Ex(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_CUBE_SHADOW?r=Kl(Gd):r=Xd,e.setTextureCube(t||r,s)}function Ax(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture2DArray(t||Vd,s)}function Rx(n){switch(n){case 5126:return cx;case 35664:return hx;case 35665:return ux;case 35666:return fx;case 35674:return dx;case 35675:return px;case 35676:return mx;case 5124:case 35670:return gx;case 35667:case 35671:return _x;case 35668:case 35672:return xx;case 35669:case 35673:return yx;case 5125:return vx;case 36294:return Mx;case 36295:return Sx;case 36296:return bx;case 35678:case 36198:case 36298:case 36306:case 35682:return wx;case 35679:case 36299:case 36307:return Tx;case 35680:case 36300:case 36308:case 36293:return Ex;case 36289:case 36303:case 36311:case 36292:return Ax}}function Cx(n,t){n.uniform1fv(this.addr,t)}function Px(n,t){let e=_r(t,this.size,2);n.uniform2fv(this.addr,e)}function Ix(n,t){let e=_r(t,this.size,3);n.uniform3fv(this.addr,e)}function Lx(n,t){let e=_r(t,this.size,4);n.uniform4fv(this.addr,e)}function Dx(n,t){let e=_r(t,this.size,4);n.uniformMatrix2fv(this.addr,!1,e)}function Nx(n,t){let e=_r(t,this.size,9);n.uniformMatrix3fv(this.addr,!1,e)}function Ux(n,t){let e=_r(t,this.size,16);n.uniformMatrix4fv(this.addr,!1,e)}function Fx(n,t){n.uniform1iv(this.addr,t)}function Ox(n,t){n.uniform2iv(this.addr,t)}function Bx(n,t){n.uniform3iv(this.addr,t)}function kx(n,t){n.uniform4iv(this.addr,t)}function zx(n,t){n.uniform1uiv(this.addr,t)}function Hx(n,t){n.uniform2uiv(this.addr,t)}function Gx(n,t){n.uniform3uiv(this.addr,t)}function Vx(n,t){n.uniform4uiv(this.addr,t)}function Wx(n,t,e){let i=this.cache,s=t.length,r=Jl(e,s);Ke(i,r)||(n.uniform1iv(this.addr,r),Qe(i,r));let o;this.type===n.SAMPLER_2D_SHADOW?o=Kl(Hd):o=zd;for(let a=0;a!==s;++a)e.setTexture2D(t[a]||o,r[a])}function Xx(n,t,e){let i=this.cache,s=t.length,r=Jl(e,s);Ke(i,r)||(n.uniform1iv(this.addr,r),Qe(i,r));for(let o=0;o!==s;++o)e.setTexture3D(t[o]||Wd,r[o])}function qx(n,t,e){let i=this.cache,s=t.length,r=Jl(e,s);Ke(i,r)||(n.uniform1iv(this.addr,r),Qe(i,r));let o;this.type===n.SAMPLER_CUBE_SHADOW?o=Kl(Gd):o=Xd;for(let a=0;a!==s;++a)e.setTextureCube(t[a]||o,r[a])}function Yx(n,t,e){let i=this.cache,s=t.length,r=Jl(e,s);Ke(i,r)||(n.uniform1iv(this.addr,r),Qe(i,r));for(let o=0;o!==s;++o)e.setTexture2DArray(t[o]||Vd,r[o])}function $x(n){switch(n){case 5126:return Cx;case 35664:return Px;case 35665:return Ix;case 35666:return Lx;case 35674:return Dx;case 35675:return Nx;case 35676:return Ux;case 5124:case 35670:return Fx;case 35667:case 35671:return Ox;case 35668:case 35672:return Bx;case 35669:case 35673:return kx;case 5125:return zx;case 36294:return Hx;case 36295:return Gx;case 36296:return Vx;case 35678:case 36198:case 36298:case 36306:case 35682:return Wx;case 35679:case 36299:case 36307:return Xx;case 35680:case 36300:case 36308:case 36293:return qx;case 36289:case 36303:case 36311:case 36292:return Yx}}var eu=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.setValue=Rx(e.type)}},nu=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.size=e.size,this.setValue=$x(e.type)}},iu=class{constructor(t){this.id=t,this.seq=[],this.map={}}setValue(t,e,i){let s=this.seq;for(let r=0,o=s.length;r!==o;++r){let a=s[r];a.setValue(t,e[a.id],i)}}},jh=/(\w+)(\])?(\[|\.)?/g;function wd(n,t){n.seq.push(t),n.map[t.id]=t}function Zx(n,t,e){let i=n.name,s=i.length;for(jh.lastIndex=0;;){let r=jh.exec(i),o=jh.lastIndex,a=r[1],l=r[2]==="]",c=r[3];if(l&&(a=a|0),c===void 0||c==="["&&o+2===s){wd(e,c===void 0?new eu(a,n,t):new nu(a,n,t));break}else{let f=e.map[a];f===void 0&&(f=new iu(a),wd(e,f)),e=f}}}var mr=class{constructor(t,e){this.seq=[],this.map={};let i=t.getProgramParameter(e,t.ACTIVE_UNIFORMS);for(let o=0;o<i;++o){let a=t.getActiveUniform(e,o),l=t.getUniformLocation(e,a.name);Zx(a,l,this)}let s=[],r=[];for(let o of this.seq)o.type===t.SAMPLER_2D_SHADOW||o.type===t.SAMPLER_CUBE_SHADOW||o.type===t.SAMPLER_2D_ARRAY_SHADOW?s.push(o):r.push(o);s.length>0&&(this.seq=s.concat(r))}setValue(t,e,i,s){let r=this.map[e];r!==void 0&&r.setValue(t,i,s)}setOptional(t,e,i){let s=e[i];s!==void 0&&this.setValue(t,i,s)}static upload(t,e,i,s){for(let r=0,o=e.length;r!==o;++r){let a=e[r],l=i[a.id];l.needsUpdate!==!1&&a.setValue(t,l.value,s)}}static seqWithValue(t,e){let i=[];for(let s=0,r=t.length;s!==r;++s){let o=t[s];o.id in e&&i.push(o)}return i}};function Td(n,t,e){let i=n.createShader(t);return n.shaderSource(i,e),n.compileShader(i),i}var Jx=37297,Kx=0;function Qx(n,t){let e=n.split(`
`),i=[],s=Math.max(t-6,0),r=Math.min(t+6,e.length);for(let o=s;o<r;o++){let a=o+1;i.push(`${a===t?">":" "} ${a}: ${e[o]}`)}return i.join(`
`)}var Ed=new oe;function jx(n){be._getMatrix(Ed,be.workingColorSpace,n);let t=`mat3( ${Ed.elements.map(e=>e.toFixed(4))} )`;switch(be.getTransfer(n)){case Hr:return[t,"LinearTransferOETF"];case Le:return[t,"sRGBTransferOETF"];default:return jt("WebGLProgram: Unsupported color space: ",n),[t,"LinearTransferOETF"]}}function Ad(n,t,e){let i=n.getShaderParameter(t,n.COMPILE_STATUS),r=(n.getShaderInfoLog(t)||"").trim();if(i&&r==="")return"";let o=/ERROR: 0:(\d+)/.exec(r);if(o){let a=parseInt(o[1]);return e.toUpperCase()+`

`+r+`

`+Qx(n.getShaderSource(t),a)}else return r}function ty(n,t){let e=jx(t);return[`vec4 ${n}( vec4 value ) {`,`	return ${e[1]}( vec4( ${e[0]} * value.rgb, value.a ) );`,"}"].join(`
`)}var ey={[wh]:"Linear",[Th]:"Reinhard",[Eh]:"Cineon",[Ah]:"ACESFilmic",[Ch]:"AgX",[So]:"Neutral",[Rh]:"Custom"};function ny(n,t){let e=ey[t];return e===void 0?(jt("WebGLProgram: Unsupported toneMapping:",t),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+e+"ToneMapping( color ); }"}var $l=new W;function iy(){be.getLuminanceCoefficients($l);let n=$l.x.toFixed(4),t=$l.y.toFixed(4),e=$l.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${t}, ${e} );`,"	return dot( weights, rgb );","}"].join(`
`)}function sy(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(Lo).join(`
`)}function ry(n){let t=[];for(let e in n){let i=n[e];i!==!1&&t.push("#define "+e+" "+i)}return t.join(`
`)}function oy(n,t){let e={},i=n.getProgramParameter(t,n.ACTIVE_ATTRIBUTES);for(let s=0;s<i;s++){let r=n.getActiveAttrib(t,s),o=r.name,a=1;r.type===n.FLOAT_MAT2&&(a=2),r.type===n.FLOAT_MAT3&&(a=3),r.type===n.FLOAT_MAT4&&(a=4),e[o]={type:r.type,location:n.getAttribLocation(t,o),locationSize:a}}return e}function Lo(n){return n!==""}function Rd(n,t){let e=t.numSpotLightShadows+t.numSpotLightMaps-t.numSpotLightShadowsWithMaps;return n.replace(/NUM_SUN_LIGHTS/g,t.numSunLights).replace(/NUM_DIR_LIGHTS/g,t.numDirLights).replace(/NUM_SPOT_LIGHTS/g,t.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,t.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,e).replace(/NUM_RECT_AREA_LIGHTS/g,t.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,t.numPointLights).replace(/NUM_HEMI_LIGHTS/g,t.numHemiLights).replace(/NUM_SUN_LIGHT_SHADOWS/g,t.numSunLightShadows).replace(/NUM_DIR_LIGHT_SHADOWS/g,t.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,t.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,t.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,t.numPointLightShadows).replace(/NUM_LIGHT_PROBE_GRIDS/g,t.numLightProbeGrids)}function Cd(n,t){return n.replace(/NUM_CLIPPING_PLANES/g,t.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,t.numClippingPlanes-t.numClipIntersection)}var ay=/^[ \t]*#include +<([\w\d./]+)>/gm;function su(n){return n.replace(ay,ly)}function ly(n,t){let e=ge[t];if(e===void 0)throw new Error("THREE.WebGLProgram: Can not resolve #include <"+t+">");return su(e)}var cy=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function Pd(n){return n.replace(cy,hy)}function hy(n,t,e,i){let s="";for(let r=parseInt(t);r<parseInt(e);r++)s+=i.replace(/\[\s*i\s*\]/g,"[ "+r+" ]").replace(/UNROLLED_LOOP_INDEX/g,r);return s}function Id(n){let t=`precision ${n.precision} float;
	precision ${n.precision} int;
	precision ${n.precision} sampler2D;
	precision ${n.precision} samplerCube;
	precision ${n.precision} sampler3D;
	precision ${n.precision} sampler2DArray;
	precision ${n.precision} sampler2DShadow;
	precision ${n.precision} samplerCubeShadow;
	precision ${n.precision} sampler2DArrayShadow;
	precision ${n.precision} isampler2D;
	precision ${n.precision} isampler3D;
	precision ${n.precision} isamplerCube;
	precision ${n.precision} isampler2DArray;
	precision ${n.precision} usampler2D;
	precision ${n.precision} usampler3D;
	precision ${n.precision} usamplerCube;
	precision ${n.precision} usampler2DArray;
	`;return n.precision==="highp"?t+=`
#define HIGH_PRECISION`:n.precision==="mediump"?t+=`
#define MEDIUM_PRECISION`:n.precision==="lowp"&&(t+=`
#define LOW_PRECISION`),t}var uy={[Mo]:"SHADOWMAP_TYPE_PCF",[hr]:"SHADOWMAP_TYPE_VSM"};function fy(n){return uy[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var dy={[fr]:"ENVMAP_MODE_REFRACTION"};function py(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":dy[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var my={[ol]:"ENVMAP_BLENDING_MULTIPLY",[Wf]:"ENVMAP_BLENDING_MIX",[Xf]:"ENVMAP_BLENDING_ADD"};function gy(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":my[n.combine]||"ENVMAP_BLENDING_NONE"}function _y(n,t,e,i){let s=n.getContext(),r=e.defines,o=e.vertexShader,a=e.fragmentShader,l=fy(e),c=e.envMapPMREM===!0?"ENVMAP_TYPE_PMREM":"ENVMAP_TYPE_CUBE",h=py(e),f=gy(e),u=sy(e),d=ry(r),_=s.createProgram(),S,m,g=e.glslVersion?"#version "+e.glslVersion+`
`:"";e.isRawShaderMaterial?(S=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,d].filter(Lo).join(`
`),S.length>0&&(S+=`
`),m=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,d].filter(Lo).join(`
`),m.length>0&&(m+=`
`)):(S=[Id(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,d,e.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",e.batching?"#define USE_BATCHING":"",e.batchingColor?"#define USE_BATCHING_COLOR":"",e.instancing?"#define USE_INSTANCING":"",e.instancingColor?"#define USE_INSTANCING_COLOR":"",e.instancingMorph?"#define USE_INSTANCING_MORPH":"",e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.map?"#define USE_MAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+h:"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.displacementMap?"#define USE_DISPLACEMENTMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.mapUv?"#define MAP_UV "+e.mapUv:"",e.alphaMapUv?"#define ALPHAMAP_UV "+e.alphaMapUv:"",e.lightMapUv?"#define LIGHTMAP_UV "+e.lightMapUv:"",e.aoMapUv?"#define AOMAP_UV "+e.aoMapUv:"",e.emissiveMapUv?"#define EMISSIVEMAP_UV "+e.emissiveMapUv:"",e.bumpMapUv?"#define BUMPMAP_UV "+e.bumpMapUv:"",e.normalMapUv?"#define NORMALMAP_UV "+e.normalMapUv:"",e.displacementMapUv?"#define DISPLACEMENTMAP_UV "+e.displacementMapUv:"",e.metalnessMapUv?"#define METALNESSMAP_UV "+e.metalnessMapUv:"",e.roughnessMapUv?"#define ROUGHNESSMAP_UV "+e.roughnessMapUv:"",e.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+e.anisotropyMapUv:"",e.clearcoatMapUv?"#define CLEARCOATMAP_UV "+e.clearcoatMapUv:"",e.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+e.clearcoatNormalMapUv:"",e.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+e.clearcoatRoughnessMapUv:"",e.diffuseRoughnessMapUv?"#define DIFFUSE_ROUGHNESSMAP_UV "+e.diffuseRoughnessMapUv:"",e.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+e.iridescenceMapUv:"",e.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+e.iridescenceThicknessMapUv:"",e.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+e.sheenColorMapUv:"",e.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+e.sheenRoughnessMapUv:"",e.specularMapUv?"#define SPECULARMAP_UV "+e.specularMapUv:"",e.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+e.specularColorMapUv:"",e.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+e.specularIntensityMapUv:"",e.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+e.transmissionMapUv:"",e.thicknessMapUv?"#define THICKNESSMAP_UV "+e.thicknessMapUv:"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexNormals?"#define HAS_NORMAL":"",e.vertexColors?"#define USE_COLOR":"",e.vertexAlphas?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.flatShading?"#define FLAT_SHADED":"",e.skinning?"#define USE_SKINNING":"",e.morphTargets?"#define USE_MORPHTARGETS":"",e.morphNormals&&e.flatShading===!1?"#define USE_MORPHNORMALS":"",e.morphColors?"#define USE_MORPHCOLORS":"",e.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+e.morphTextureStride:"",e.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+e.morphTargetsCount:"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.sizeAttenuation?"#define USE_SIZEATTENUATION":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(Lo).join(`
`),m=[Id(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,d,e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",e.map?"#define USE_MAP":"",e.matcap?"#define USE_MATCAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+c:"",e.envMap?"#define "+h:"",e.envMap?"#define "+f:"",e.envMapPMREM?"#define ENVMAP_MAX_LOD "+e.envMapMaxLod+".0":"",e.envMapPMREM?"#define ENVMAP_SIZE "+e.envMapSize+".0":"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoat?"#define USE_CLEARCOAT":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughness?"#define USE_DIFFUSE_ROUGHNESS":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.dispersion?"#define USE_DISPERSION":"",e.retroreflection?"#define USE_RETROREFLECTION":"",e.iridescence?"#define USE_IRIDESCENCE":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaTest?"#define USE_ALPHATEST":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.sheen?"#define USE_SHEEN":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexColors||e.instancingColor?"#define USE_COLOR":"",e.vertexAlphas||e.batchingColor?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.gradientMap?"#define USE_GRADIENTMAP":"",e.flatShading?"#define FLAT_SHADED":"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",e.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",e.toneMapping!==fi?"#define TONE_MAPPING":"",e.toneMapping!==fi?ge.tonemapping_pars_fragment:"",e.toneMapping!==fi?ny("toneMapping",e.toneMapping):"",e.dithering?"#define DITHERING":"",e.opaque?"#define OPAQUE":"",ge.colorspace_pars_fragment,ty("linearToOutputTexel",e.outputColorSpace),iy(),e.useDepthPacking?"#define DEPTH_PACKING "+e.depthPacking:"",`
`].filter(Lo).join(`
`)),o=su(o),o=Rd(o,e),o=Cd(o,e),a=su(a),a=Rd(a,e),a=Cd(a,e),o=Pd(o),a=Pd(a),e.isRawShaderMaterial!==!0&&(g=`#version 300 es
`,S=[u,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+S,m=["#define varying in",e.glslVersion===zh?"":"layout(location = 0) out highp vec4 pc_fragColor;",e.glslVersion===zh?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+m);let x=g+S+o,w=g+m+a,M=Td(s,s.VERTEX_SHADER,x),C=Td(s,s.FRAGMENT_SHADER,w);s.attachShader(_,M),s.attachShader(_,C),e.index0AttributeName!==void 0?s.bindAttribLocation(_,0,e.index0AttributeName):e.hasPositionAttribute===!0&&s.bindAttribLocation(_,0,"position"),s.linkProgram(_);function T(E){if(n.debug.checkShaderErrors){let R=s.getProgramInfoLog(_)||"",O=s.getShaderInfoLog(M)||"",H=s.getShaderInfoLog(C)||"",N=R.trim(),D=O.trim(),U=H.trim(),I=!0,k=!0;if(s.getProgramParameter(_,s.LINK_STATUS)===!1)if(I=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(s,_,M,C);else{let V=Ad(s,M,"vertex"),K=Ad(s,C,"fragment");ne("WebGLProgram: Shader Error "+s.getError()+" - VALIDATE_STATUS "+s.getProgramParameter(_,s.VALIDATE_STATUS)+`

Material Name: `+E.name+`
Material Type: `+E.type+`

Program Info Log: `+N+`
`+V+`
`+K)}else N!==""?jt("WebGLProgram: Program Info Log:",N):(D===""||U==="")&&(k=!1);k&&(E.diagnostics={runnable:I,programLog:N,vertexShader:{log:D,prefix:S},fragmentShader:{log:U,prefix:m}})}s.deleteShader(M),s.deleteShader(C),p=new mr(s,_),v=oy(s,_)}let p;this.getUniforms=function(){return p===void 0&&T(this),p};let v;this.getAttributes=function(){return v===void 0&&T(this),v};let A=e.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return A===!1&&(A=s.getProgramParameter(_,Jx)),A},this.destroy=function(){i.releaseStatesOfProgram(this),s.deleteProgram(_),this.program=void 0},this.type=e.shaderType,this.name=e.shaderName,this.id=Kx++,this.cacheKey=t,this.usedTimes=1,this.program=_,this.vertexShader=M,this.fragmentShader=C,this}var xy=0,ru=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(t,e,i){let s=this._getShaderCacheForMaterial(t);return s.has(e)===!1&&(s.add(e),e.usedTimes++),s.has(i)===!1&&(s.add(i),i.usedTimes++),this}remove(t){let e=this.materialCache.get(t);for(let i of e)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(t),this}getVertexShaderStage(t){return this._getShaderStage(t.vertexShader)}getFragmentShaderStage(t){return this._getShaderStage(t.fragmentShader)}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(t){let e=this.materialCache,i=e.get(t);return i===void 0&&(i=new Set,e.set(t,i)),i}_getShaderStage(t){let e=this.shaderCache,i=e.get(t);return i===void 0&&(i=new ou(t),e.set(t,i)),i}},ou=class{constructor(t){this.id=xy++,this.code=t,this.usedTimes=0}};function yy(n){return n===ns||n===Ro||n===Co}function vy(n,t,e,i,s,r){let o=new sr,a=new ru,l=new Set,c=[],h=new Map,f=i.logarithmicDepthBuffer,u={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function d(p){return l.add(p),p===0?"uv":`uv${p}`}function _(p,v,A,E,R,O){let H=E.fog,N=R.geometry,D=p.isMeshStandardMaterial||p.isMeshLambertMaterial||p.isMeshPhongMaterial?E.environment:null,U=p.isMeshStandardMaterial||p.isMeshLambertMaterial&&!p.envMap||p.isMeshPhongMaterial&&!p.envMap,I=t.get(p.envMap||D,U),k=u[p.type],V=i.precision;p.precision!==null&&(V=i.getMaxPrecision(p.precision),V!==p.precision&&jt("WebGLProgram.getParameters:",p.precision,"not supported, using",V,"instead."));let K=N.morphAttributes.position||N.morphAttributes.normal||N.morphAttributes.color,at=K!==void 0?K.length:0,_t=0;N.morphAttributes.position!==void 0&&(_t=1),N.morphAttributes.normal!==void 0&&(_t=2),N.morphAttributes.color!==void 0&&(_t=3);let Nt,j,wt,It;if(k){let P=pi[k];Nt=P.vertexShader,j=P.fragmentShader}else{Nt=p.vertexShader,j=p.fragmentShader;let P=a.getVertexShaderStage(p),X=a.getFragmentShaderStage(p);a.update(p,P,X),wt=P.id,It=X.id}let Vt=n.getRenderTarget(),Et=n.state.buffers.depth.getReversed(),Ot=R.isInstancedMesh===!0,xe=R.isBatchedMesh===!0,$t=!!p.map,te=!!p.matcap,ue=!!I,lt=ue&&I.isPMREMTexture===!0,ht=!!p.aoMap,ft=!!p.lightMap,Pt=!!p.bumpMap&&p.wireframe===!1,yt=!!p.normalMap,ee=!!p.displacementMap,Bt=!!p.emissiveMap,fe=!!p.metalnessMap,Zt=!!p.roughnessMap,ye=p.anisotropy>0,z=p.clearcoat>0,se=p.diffuseRoughness>0,de=p.dispersion>0,we=p.retroreflectivity>0,At=p.iridescence>0,Ne=p.sheen>0,Wt=p.transmission>0,Jt=ye&&!!p.anisotropyMap,L=z&&!!p.clearcoatMap,y=z&&!!p.clearcoatNormalMap,Y=z&&!!p.clearcoatRoughnessMap,dt=se&&!!p.diffuseRoughnessMap,rt=At&&!!p.iridescenceMap,St=At&&!!p.iridescenceThicknessMap,ct=Ne&&!!p.sheenColorMap,it=Ne&&!!p.sheenRoughnessMap,st=!!p.specularMap,vt=!!p.specularColorMap,F=!!p.specularIntensityMap,ot=Wt&&!!p.transmissionMap,et=Wt&&!!p.thicknessMap,bt=!!p.gradientMap,gt=!!p.alphaMap,Mt=p.alphaTest>0,Gt=!!p.alphaHash,ie=!!p.extensions,pt=fi;p.toneMapped&&(Vt===null||Vt.isXRRenderTarget===!0)&&(pt=n.toneMapping);let Xt=lt?I.isCompressedCubeTexture?I.image[0].mipmaps:I.mipmaps:null,Kt={shaderID:k,shaderType:p.type,shaderName:p.name,vertexShader:Nt,fragmentShader:j,defines:p.defines,customVertexShaderID:wt,customFragmentShaderID:It,isRawShaderMaterial:p.isRawShaderMaterial===!0,glslVersion:p.glslVersion,precision:V,batching:xe,batchingColor:xe&&R._colorsTexture!==null,instancing:Ot,instancingColor:Ot&&R.instanceColor!==null,instancingMorph:Ot&&R.morphTexture!==null,outputColorSpace:Vt===null?n.outputColorSpace:Vt.isXRRenderTarget===!0?Vt.texture.colorSpace:be.workingColorSpace,alphaToCoverage:!!p.alphaToCoverage,map:$t,matcap:te,envMap:ue,envMapMode:ue&&I.mapping,envMapPMREM:lt,envMapMaxLod:lt?Xt.length-1:null,envMapSize:lt?Xt[0].width:null,aoMap:ht,lightMap:ft,bumpMap:Pt,normalMap:yt,displacementMap:ee,emissiveMap:Bt,normalMapObjectSpace:yt&&p.normalMapType===$f,normalMapTangentSpace:yt&&p.normalMapType===Po,packedNormalMap:yt&&p.normalMapType===Po&&yy(p.normalMap.format),metalnessMap:fe,roughnessMap:Zt,anisotropy:ye,anisotropyMap:Jt,clearcoat:z,clearcoatMap:L,clearcoatNormalMap:y,clearcoatRoughnessMap:Y,diffuseRoughness:se,diffuseRoughnessMap:dt,dispersion:de,retroreflection:we,iridescence:At,iridescenceMap:rt,iridescenceThicknessMap:St,sheen:Ne,sheenColorMap:ct,sheenRoughnessMap:it,specularMap:st,specularColorMap:vt,specularIntensityMap:F,transmission:Wt,transmissionMap:ot,thicknessMap:et,gradientMap:bt,opaque:p.transparent===!1&&p.blending===ur&&p.alphaToCoverage===!1,alphaMap:gt,alphaTest:Mt,alphaHash:Gt,combine:p.combine,mapUv:$t&&d(p.map.channel),aoMapUv:ht&&d(p.aoMap.channel),lightMapUv:ft&&d(p.lightMap.channel),bumpMapUv:Pt&&d(p.bumpMap.channel),normalMapUv:yt&&d(p.normalMap.channel),displacementMapUv:ee&&d(p.displacementMap.channel),emissiveMapUv:Bt&&d(p.emissiveMap.channel),metalnessMapUv:fe&&d(p.metalnessMap.channel),roughnessMapUv:Zt&&d(p.roughnessMap.channel),anisotropyMapUv:Jt&&d(p.anisotropyMap.channel),clearcoatMapUv:L&&d(p.clearcoatMap.channel),clearcoatNormalMapUv:y&&d(p.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:Y&&d(p.clearcoatRoughnessMap.channel),diffuseRoughnessMapUv:dt&&d(p.diffuseRoughnessMap.channel),iridescenceMapUv:rt&&d(p.iridescenceMap.channel),iridescenceThicknessMapUv:St&&d(p.iridescenceThicknessMap.channel),sheenColorMapUv:ct&&d(p.sheenColorMap.channel),sheenRoughnessMapUv:it&&d(p.sheenRoughnessMap.channel),specularMapUv:st&&d(p.specularMap.channel),specularColorMapUv:vt&&d(p.specularColorMap.channel),specularIntensityMapUv:F&&d(p.specularIntensityMap.channel),transmissionMapUv:ot&&d(p.transmissionMap.channel),thicknessMapUv:et&&d(p.thicknessMap.channel),alphaMapUv:gt&&d(p.alphaMap.channel),vertexTangents:!!N.attributes.tangent&&(yt||ye),vertexNormals:!!N.attributes.normal,vertexColors:p.vertexColors,vertexAlphas:p.vertexColors===!0&&!!N.attributes.color&&N.attributes.color.itemSize===4,pointsUvs:R.isPoints===!0&&!!N.attributes.uv&&($t||gt),fog:!!H,useFog:p.fog===!0,fogExp2:!!H&&H.isFogExp2,flatShading:p.wireframe===!1&&(p.flatShading===!0||N.attributes.normal===void 0&&yt===!1&&(p.isMeshLambertMaterial||p.isMeshPhongMaterial||p.isMeshStandardMaterial||p.isMeshPhysicalMaterial)),sizeAttenuation:p.sizeAttenuation===!0,logarithmicDepthBuffer:f,reversedDepthBuffer:Et,skinning:R.isSkinnedMesh===!0,hasPositionAttribute:N.attributes.position!==void 0,morphTargets:N.morphAttributes.position!==void 0,morphNormals:N.morphAttributes.normal!==void 0,morphColors:N.morphAttributes.color!==void 0,morphTargetsCount:at,morphTextureStride:_t,numSunLights:v.sun.length,numDirLights:v.directional.length,numPointLights:v.point.length,numSpotLights:v.spot.length,numSpotLightMaps:v.spotLightMap.length,numRectAreaLights:v.rectArea.length,numHemiLights:v.hemi.length,numSunLightShadows:v.sunShadowMap.length,numDirLightShadows:v.directionalShadowMap.length,numPointLightShadows:v.pointShadowMap.length,numSpotLightShadows:v.spotShadowMap.length,numSpotLightShadowsWithMaps:v.numSpotLightShadowsWithMaps,numLightProbes:v.numLightProbes,numLightProbeGrids:O.filter(P=>P.texture!==null).length,numClippingPlanes:r.numPlanes,numClipIntersection:r.numIntersection,dithering:p.dithering,shadowMapEnabled:n.shadowMap.enabled&&A.length>0,shadowMapType:n.shadowMap.type,toneMapping:pt,decodeVideoTexture:$t&&p.map.isVideoTexture===!0&&be.getTransfer(p.map.colorSpace)===Le,decodeVideoTextureEmissive:Bt&&p.emissiveMap.isVideoTexture===!0&&be.getTransfer(p.emissiveMap.colorSpace)===Le,premultipliedAlpha:p.premultipliedAlpha,doubleSided:p.side===In,flipSided:p.side===ln,useDepthPacking:p.depthPacking>=0,depthPacking:p.depthPacking||0,index0AttributeName:p.index0AttributeName,extensionClipCullDistance:ie&&p.extensions.clipCullDistance===!0&&e.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(ie&&p.extensions.multiDraw===!0||xe)&&e.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:e.has("KHR_parallel_shader_compile"),customProgramCacheKey:p.customProgramCacheKey()};return Kt.vertexUv1s=l.has(1),Kt.vertexUv2s=l.has(2),Kt.vertexUv3s=l.has(3),l.clear(),Kt}function S(p){let v=[];if(p.shaderID?v.push(p.shaderID):(v.push(p.customVertexShaderID),v.push(p.customFragmentShaderID)),p.defines!==void 0)for(let A in p.defines)v.push(A),v.push(p.defines[A]);return p.isRawShaderMaterial===!1&&(m(v,p),g(v,p),v.push(n.outputColorSpace)),v.push(p.customProgramCacheKey),v.join()}function m(p,v){p.push(v.precision),p.push(v.outputColorSpace),p.push(v.envMapMode),p.push(v.envMapPMREM),p.push(v.envMapMaxLod),p.push(v.envMapSize),p.push(v.mapUv),p.push(v.alphaMapUv),p.push(v.lightMapUv),p.push(v.aoMapUv),p.push(v.bumpMapUv),p.push(v.normalMapUv),p.push(v.displacementMapUv),p.push(v.emissiveMapUv),p.push(v.metalnessMapUv),p.push(v.roughnessMapUv),p.push(v.anisotropyMapUv),p.push(v.clearcoatMapUv),p.push(v.clearcoatNormalMapUv),p.push(v.clearcoatRoughnessMapUv),p.push(v.diffuseRoughnessMapUv),p.push(v.iridescenceMapUv),p.push(v.iridescenceThicknessMapUv),p.push(v.sheenColorMapUv),p.push(v.sheenRoughnessMapUv),p.push(v.specularMapUv),p.push(v.specularColorMapUv),p.push(v.specularIntensityMapUv),p.push(v.transmissionMapUv),p.push(v.thicknessMapUv),p.push(v.combine),p.push(v.fogExp2),p.push(v.sizeAttenuation),p.push(v.morphTargetsCount),p.push(v.numSunLights),p.push(v.numDirLights),p.push(v.numPointLights),p.push(v.numSpotLights),p.push(v.numSpotLightMaps),p.push(v.numHemiLights),p.push(v.numRectAreaLights),p.push(v.numSunLightShadows),p.push(v.numDirLightShadows),p.push(v.numPointLightShadows),p.push(v.numSpotLightShadows),p.push(v.numSpotLightShadowsWithMaps),p.push(v.numLightProbes),p.push(v.numLightProbeGrids),p.push(v.shadowMapType),p.push(v.toneMapping),p.push(v.numClippingPlanes),p.push(v.numClipIntersection),p.push(v.depthPacking)}function g(p,v){o.disableAll(),v.instancing&&o.enable(0),v.instancingColor&&o.enable(1),v.instancingMorph&&o.enable(2),v.matcap&&o.enable(3),v.envMap&&o.enable(4),v.normalMapObjectSpace&&o.enable(5),v.normalMapTangentSpace&&o.enable(6),v.clearcoat&&o.enable(7),v.iridescence&&o.enable(8),v.alphaTest&&o.enable(9),v.vertexColors&&o.enable(10),v.vertexAlphas&&o.enable(11),v.vertexUv1s&&o.enable(12),v.vertexUv2s&&o.enable(13),v.vertexUv3s&&o.enable(14),v.vertexTangents&&o.enable(15),v.anisotropy&&o.enable(16),v.alphaHash&&o.enable(17),v.batching&&o.enable(18),v.dispersion&&o.enable(19),v.retroreflection&&o.enable(24),v.diffuseRoughness&&o.enable(25),v.batchingColor&&o.enable(20),v.gradientMap&&o.enable(21),v.packedNormalMap&&o.enable(22),v.vertexNormals&&o.enable(23),p.push(o.mask),o.disableAll(),v.fog&&o.enable(0),v.useFog&&o.enable(1),v.flatShading&&o.enable(2),v.logarithmicDepthBuffer&&o.enable(3),v.reversedDepthBuffer&&o.enable(4),v.skinning&&o.enable(5),v.morphTargets&&o.enable(6),v.morphNormals&&o.enable(7),v.morphColors&&o.enable(8),v.premultipliedAlpha&&o.enable(9),v.shadowMapEnabled&&o.enable(10),v.doubleSided&&o.enable(11),v.flipSided&&o.enable(12),v.useDepthPacking&&o.enable(13),v.dithering&&o.enable(14),v.transmission&&o.enable(15),v.sheen&&o.enable(16),v.opaque&&o.enable(17),v.pointsUvs&&o.enable(18),v.decodeVideoTexture&&o.enable(19),v.decodeVideoTextureEmissive&&o.enable(20),v.alphaToCoverage&&o.enable(21),v.numLightProbeGrids>0&&o.enable(22),v.hasPositionAttribute&&o.enable(23),p.push(o.mask)}function x(p){let v=u[p.type],A;if(v){let E=pi[v];A=fd.clone(E.uniforms)}else A=p.uniforms;return A}function w(p,v){let A=h.get(v);return A!==void 0?++A.usedTimes:(A=new _y(n,v,p,s),c.push(A),h.set(v,A)),A}function M(p){if(--p.usedTimes===0){let v=c.indexOf(p);c[v]=c[c.length-1],c.pop(),h.delete(p.cacheKey),p.destroy()}}function C(p){a.remove(p)}function T(){a.dispose()}return{getParameters:_,getProgramCacheKey:S,getUniforms:x,acquireProgram:w,releaseProgram:M,releaseShaderCache:C,programs:c,dispose:T}}function My(){let n=new WeakMap;function t(o){return n.has(o)}function e(o){let a=n.get(o);return a===void 0&&(a={},n.set(o,a)),a}function i(o){n.delete(o)}function s(o,a,l){n.get(o)[a]=l}function r(){n=new WeakMap}return{has:t,get:e,remove:i,update:s,dispose:r}}function Sy(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.material.id!==t.material.id?n.material.id-t.material.id:n.materialVariant!==t.materialVariant?n.materialVariant-t.materialVariant:n.z!==t.z?n.z-t.z:n.id-t.id}function Ld(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.z!==t.z?t.z-n.z:n.id-t.id}function Dd(){let n=[],t=0,e=[],i=[],s=[];function r(){t=0,e.length=0,i.length=0,s.length=0}function o(u){let d=0;return u.isInstancedMesh&&(d+=2),u.isSkinnedMesh&&(d+=1),d}function a(u,d,_,S,m,g){let x=n[t];return x===void 0?(x={id:u.id,object:u,geometry:d,material:_,materialVariant:o(u),groupOrder:S,renderOrder:u.renderOrder,z:m,group:g},n[t]=x):(x.id=u.id,x.object=u,x.geometry=d,x.material=_,x.materialVariant=o(u),x.groupOrder=S,x.renderOrder=u.renderOrder,x.z=m,x.group=g),t++,x}function l(u,d,_,S,m,g,x){x.reversedDepth===!0&&(m=-m);let w=a(u,d,_,S,m,g);_.transmission>0?i.push(w):_.transparent===!0?s.push(w):e.push(w)}function c(u,d,_,S,m,g){let x=a(u,d,_,S,m,g);_.transmission>0?i.unshift(x):_.transparent===!0?s.unshift(x):e.unshift(x)}function h(u,d){e.length>1&&e.sort(u||Sy),i.length>1&&i.sort(d||Ld),s.length>1&&s.sort(d||Ld)}function f(){for(let u=t,d=n.length;u<d;u++){let _=n[u];if(_.id===null)break;_.id=null,_.object=null,_.geometry=null,_.material=null,_.group=null}}return{opaque:e,transmissive:i,transparent:s,init:r,push:l,unshift:c,finish:f,sort:h}}function by(){let n=new WeakMap;function t(i,s){let r=n.get(i),o;return r===void 0?(o=new Dd,n.set(i,[o])):s>=r.length?(o=new Dd,r.push(o)):o=r[s],o}function e(){n=new WeakMap}return{get:t,dispose:e}}function wy(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={direction:new W,color:new ce};break;case"SpotLight":e={position:new W,direction:new W,color:new ce,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":e={position:new W,color:new ce,distance:0,decay:0};break;case"HemisphereLight":e={direction:new W,skyColor:new ce,groundColor:new ce};break;case"RectAreaLight":e={color:new ce,position:new W,halfWidth:new W,halfHeight:new W};break}return n[t.id]=e,e}}}function Ty(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new xt};break;case"SpotLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new xt};break;case"PointLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new xt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[t.id]=e,e}}}var Ey=0;function Ay(n,t){return(t.castShadow?2:0)-(n.castShadow?2:0)+(t.map?1:0)-(n.map?1:0)}function Ry(n){let t=new wy,e=Ty(),i={version:0,hash:{sunLength:-1,directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numSunShadows:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],sun:[],sunShadow:[],sunShadowMap:[],sunShadowMatrix:[],sunShadowCascade:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let c=0;c<9;c++)i.probe.push(new W);let s=new W,r=new De,o=new De;function a(c){let h=0,f=0,u=0;for(let O=0;O<9;O++)i.probe[O].set(0,0,0);let d=0,_=0,S=0,m=0,g=0,x=0,w=0,M=0,C=0,T=0,p=0,v=0,A=0,E=0;c.sort(Ay);for(let O=0,H=c.length;O<H;O++){let N=c[O],D=N.color,U=N.intensity,I=N.distance,k=null;if(N.shadow&&N.shadow.map&&(N.shadow.map.texture.format===ns?k=N.shadow.map.texture:k=N.shadow.map.depthTexture||N.shadow.map.texture),N.isAmbientLight)h+=D.r*U,f+=D.g*U,u+=D.b*U;else if(N.isLightProbe){for(let V=0;V<9;V++)i.probe[V].addScaledVector(N.sh.coefficients[V],U);E++}else if(N.isSunLight){let V=t.get(N);if(V.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let K=N.shadow,at=e.get(N);at.shadowIntensity=K.intensity,at.shadowBias=K.bias,at.shadowNormalBias=K.normalBias,at.shadowRadius=K.radius,at.shadowMapSize.copy(K.mapSize).multiply(K.getFrameExtents()),i.sunShadow[_]=at,i.sunShadowMap[_]=k;let _t=K.getViewportCount();for(let Nt=0;Nt<_t;Nt++)i.sunShadowMatrix[S+Nt]=K.getMatrix(Nt),i.sunShadowCascade[S+Nt]=K._cascadeData[Nt];S+=_t,_++}i.sun[d]=V,d++}else if(N.isDirectionalLight){let V=t.get(N);if(V.color.copy(N.color).multiplyScalar(N.intensity),N.castShadow){let K=N.shadow,at=e.get(N);at.shadowIntensity=K.intensity,at.shadowBias=K.bias,at.shadowNormalBias=K.normalBias,at.shadowRadius=K.radius,at.shadowMapSize=K.mapSize,i.directionalShadow[m]=at,i.directionalShadowMap[m]=k,i.directionalShadowMatrix[m]=N.shadow.matrix,C++}i.directional[m]=V,m++}else if(N.isSpotLight){let V=t.get(N);V.position.setFromMatrixPosition(N.matrixWorld),V.color.copy(D).multiplyScalar(U),V.distance=I,V.coneCos=Math.cos(N.angle),V.penumbraCos=Math.cos(N.angle*(1-N.penumbra)),V.decay=N.decay,i.spot[x]=V;let K=N.shadow;if(N.map&&(i.spotLightMap[v]=N.map,v++,K.updateMatrices(N),N.castShadow&&A++),i.spotLightMatrix[x]=K.matrix,N.castShadow){let at=e.get(N);at.shadowIntensity=K.intensity,at.shadowBias=K.bias,at.shadowNormalBias=K.normalBias,at.shadowRadius=K.radius,at.shadowMapSize=K.mapSize,i.spotShadow[x]=at,i.spotShadowMap[x]=k,p++}x++}else if(N.isRectAreaLight){let V=t.get(N);V.color.copy(D).multiplyScalar(U),V.halfWidth.set(N.width*.5,0,0),V.halfHeight.set(0,N.height*.5,0),i.rectArea[w]=V,w++}else if(N.isPointLight){let V=t.get(N);if(V.color.copy(N.color).multiplyScalar(N.intensity),V.distance=N.distance,V.decay=N.decay,N.castShadow){let K=N.shadow,at=e.get(N);at.shadowIntensity=K.intensity,at.shadowBias=K.bias,at.shadowNormalBias=K.normalBias,at.shadowRadius=K.radius,at.shadowMapSize=K.mapSize,at.shadowCameraNear=K.camera.near,at.shadowCameraFar=K.camera.far,i.pointShadow[g]=at,i.pointShadowMap[g]=k,i.pointShadowMatrix[g]=N.shadow.matrix,T++}i.point[g]=V,g++}else if(N.isHemisphereLight){let V=t.get(N);V.skyColor.copy(N.color).multiplyScalar(U),V.groundColor.copy(N.groundColor).multiplyScalar(U),i.hemi[M]=V,M++}}w>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=Dt.LTC_FLOAT_1,i.rectAreaLTC2=Dt.LTC_FLOAT_2):(i.rectAreaLTC1=Dt.LTC_HALF_1,i.rectAreaLTC2=Dt.LTC_HALF_2)),i.ambient[0]=h,i.ambient[1]=f,i.ambient[2]=u;let R=i.hash;(R.sunLength!==d||R.directionalLength!==m||R.pointLength!==g||R.spotLength!==x||R.rectAreaLength!==w||R.hemiLength!==M||R.numSunShadows!==_||R.numDirectionalShadows!==C||R.numPointShadows!==T||R.numSpotShadows!==p||R.numSpotMaps!==v||R.numLightProbes!==E)&&(i.sun.length=d,i.directional.length=m,i.spot.length=x,i.rectArea.length=w,i.point.length=g,i.hemi.length=M,i.sunShadow.length=_,i.sunShadowMap.length=_,i.sunShadowMatrix.length=S,i.sunShadowCascade.length=S,i.directionalShadow.length=C,i.directionalShadowMap.length=C,i.directionalShadowMatrix.length=C,i.pointShadow.length=T,i.pointShadowMap.length=T,i.pointShadowMatrix.length=T,i.spotShadow.length=p,i.spotShadowMap.length=p,i.spotLightMatrix.length=p+v-A,i.spotLightMap.length=v,i.numSpotLightShadowsWithMaps=A,i.numLightProbes=E,R.sunLength=d,R.directionalLength=m,R.pointLength=g,R.spotLength=x,R.rectAreaLength=w,R.hemiLength=M,R.numSunShadows=_,R.numDirectionalShadows=C,R.numPointShadows=T,R.numSpotShadows=p,R.numSpotMaps=v,R.numLightProbes=E,i.version=Ey++)}function l(c,h){let f=0,u=0,d=0,_=0,S=0,m=0,g=h.matrixWorldInverse;for(let x=0,w=c.length;x<w;x++){let M=c[x];if(M.isSunLight){let C=i.sun[f];C.direction.setFromMatrixPosition(M.matrixWorld),C.direction.transformDirection(g),f++}else if(M.isDirectionalLight){let C=i.directional[u];C.direction.setFromMatrixPosition(M.matrixWorld),s.setFromMatrixPosition(M.target.matrixWorld),C.direction.sub(s),C.direction.transformDirection(g),u++}else if(M.isSpotLight){let C=i.spot[_];C.position.setFromMatrixPosition(M.matrixWorld),C.position.applyMatrix4(g),C.direction.setFromMatrixPosition(M.matrixWorld),s.setFromMatrixPosition(M.target.matrixWorld),C.direction.sub(s),C.direction.transformDirection(g),_++}else if(M.isRectAreaLight){let C=i.rectArea[S];C.position.setFromMatrixPosition(M.matrixWorld),C.position.applyMatrix4(g),o.identity(),r.copy(M.matrixWorld),r.premultiply(g),o.extractRotation(r),C.halfWidth.set(M.width*.5,0,0),C.halfHeight.set(0,M.height*.5,0),C.halfWidth.applyMatrix4(o),C.halfHeight.applyMatrix4(o),S++}else if(M.isPointLight){let C=i.point[d];C.position.setFromMatrixPosition(M.matrixWorld),C.position.applyMatrix4(g),d++}else if(M.isHemisphereLight){let C=i.hemi[m];C.direction.setFromMatrixPosition(M.matrixWorld),C.direction.transformDirection(g),m++}}}return{setup:a,setupView:l,state:i}}function Nd(n){let t=new Ry(n),e=[],i=[],s=[];function r(f){h.camera=f,e.length=0,i.length=0,s.length=0}function o(f){f.isLightProbeGrid?s.push(f):e.push(f)}function a(f){i.push(f)}function l(){t.setup(e),s.sort((f,u)=>f.priority-u.priority||f.id-u.id)}function c(f){t.setupView(e,f)}let h={lightsArray:e,shadowsArray:i,lightProbeGridArray:s,camera:null,lights:t,transmissionRenderTarget:{},textureUnits:0};return{init:r,state:h,setupLights:l,setupLightsView:c,pushLight:o,pushShadow:a}}function Cy(n){let t=new WeakMap;function e(s,r=0){let o=t.get(s),a;return o===void 0?(a=new Nd(n),t.set(s,[a])):r>=o.length?(a=new Nd(n),o.push(a)):a=o[r],a}function i(){t=new WeakMap}return{get:e,dispose:i}}var Py=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,Iy=`uniform sampler2D shadow_pass;
uniform vec2 resolution;
uniform float radius;
void main() {
	const float samples = float( VSM_SAMPLES );
	float mean = 0.0;
	float squared_mean = 0.0;
	float uvStride = samples <= 1.0 ? 0.0 : 2.0 / ( samples - 1.0 );
	float uvStart = samples <= 1.0 ? 0.0 : - 1.0;
	for ( float i = 0.0; i < samples; i ++ ) {
		float uvOffset = uvStart + i * uvStride;
		#ifdef HORIZONTAL_PASS
			vec2 distribution = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( uvOffset, 0.0 ) * radius ) / resolution ).rg;
			mean += distribution.x;
			squared_mean += distribution.y * distribution.y + distribution.x * distribution.x;
		#else
			float depth = texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( 0.0, uvOffset ) * radius ) / resolution ).r;
			mean += depth;
			squared_mean += depth * depth;
		#endif
	}
	mean = mean / samples;
	squared_mean = squared_mean / samples;
	float std_dev = sqrt( max( 0.0, squared_mean - mean * mean ) );
	gl_FragColor = vec4( mean, std_dev, 0.0, 1.0 );
}`,Ly=[new W(1,0,0),new W(-1,0,0),new W(0,1,0),new W(0,-1,0),new W(0,0,1),new W(0,0,-1)],Dy=[new W(0,-1,0),new W(0,-1,0),new W(0,0,1),new W(0,0,-1),new W(0,-1,0),new W(0,-1,0)],Ud=new De,Io=new W,tu=new W;function Ny(n,t,e){let i=new $i,s=new xt,r=new xt,o=new He,a=new qa,l=new Ya,c={},h=e.maxTextureSize,f={[es]:ln,[ln]:es,[In]:In},u=new hi({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new xt},radius:{value:4}},vertexShader:Py,fragmentShader:Iy}),d=u.clone();d.defines.HORIZONTAL_PASS=1;let _=new an;_.setAttribute("position",new Yn(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let S=new Ae(_,u),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=Mo;let g=this.type;this.render=function(T,p,v){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||T.length===0)return;this.type===Tf&&(jt("WebGLShadowMap: PCFSoftShadowMap has been removed. Using PCFShadowMap instead."),this.type=Mo);let A=n.getRenderTarget(),E=n.getActiveCubeFace(),R=n.getActiveMipmapLevel(),O=n.state;O.setBlending(bs),O.buffers.depth.getReversed()===!0?O.buffers.color.setClear(0,0,0,0):O.buffers.color.setClear(1,1,1,1),O.buffers.depth.setTest(!0),O.setScissorTest(!1);let H=g!==this.type;H&&p.traverse(function(N){N.material&&(Array.isArray(N.material)?N.material.forEach(D=>D.needsUpdate=!0):N.material.needsUpdate=!0)});for(let N=0,D=T.length;N<D;N++){let U=T[N],I=U.shadow;if(I===void 0){jt("WebGLShadowMap:",U,"has no shadow.");continue}if(I.autoUpdate===!1&&I.needsUpdate===!1)continue;s.copy(I.mapSize);let k=I.getFrameExtents();s.multiply(k),r.copy(I.mapSize),(s.x>h||s.y>h)&&(s.x>h&&(r.x=Math.floor(h/k.x),s.x=r.x*k.x,I.mapSize.x=r.x),s.y>h&&(r.y=Math.floor(h/k.y),s.y=r.y*k.y,I.mapSize.y=r.y));let V=n.state.buffers.depth.getReversed();if(I.camera._reversedDepth=V,I.map===null||H===!0){if(I.map!==null&&(I.map.depthTexture!==null&&(I.map.depthTexture.dispose(),I.map.depthTexture=null),I.map.dispose()),this.type===hr){if(U.isPointLight){jt("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}I.map=new Rn(s.x,s.y,{format:ns,type:Jn,minFilter:yn,magFilter:yn,generateMipmaps:!1}),I.map.texture.name=U.name+".shadowMap",I.map.depthTexture=new Ri(s.x,s.y,zn),I.map.depthTexture.name=U.name+".shadowMapDepth",I.map.depthTexture.format=Ei,I.map.depthTexture.compareFunction=null,I.map.depthTexture.minFilter=nn,I.map.depthTexture.magFilter=nn}else U.isPointLight?(I.map=new Do(s.x),I.map.depthTexture=new Jr(s.x,Zn)):(I.map=new Rn(s.x,s.y),I.map.depthTexture=new Ri(s.x,s.y,Zn)),I.map.depthTexture.name=U.name+".shadowMap",I.map.depthTexture.format=Ei,this.type===Mo?(I.map.depthTexture.compareFunction=V?Bh:Oh,I.map.depthTexture.minFilter=yn,I.map.depthTexture.magFilter=yn):(I.map.depthTexture.compareFunction=null,I.map.depthTexture.minFilter=nn,I.map.depthTexture.magFilter=nn);I.camera.updateProjectionMatrix()}I.map.isWebGLCubeRenderTarget!==!0&&(I.map.width!==s.x||I.map.height!==s.y)&&I.map.setSize(s.x,s.y);let K=I.map.isWebGLCubeRenderTarget?6:I.getViewportCount();U.isPointLight!==!0&&I.updateMatrices(U,v);let at=(I.camera.layers.mask&4294967294)!==0?I.camera.layers:v.layers;for(let _t=0;_t<K;_t++){let Nt=I.getCamera(_t);if(U.isPointLight){let j=I.camera,wt=I.matrix,It=U.distance||j.far;It!==j.far&&(j.far=It,j.updateProjectionMatrix()),Io.setFromMatrixPosition(U.matrixWorld),j.position.copy(Io),tu.copy(j.position),tu.add(Ly[_t]),j.up.copy(Dy[_t]),j.lookAt(tu),j.updateMatrixWorld(),wt.makeTranslation(-Io.x,-Io.y,-Io.z),Ud.multiplyMatrices(j.projectionMatrix,j.matrixWorldInverse),I._frustum.setFromProjectionMatrix(Ud,j.coordinateSystem,j.reversedDepth)}if(I.map.isWebGLCubeRenderTarget)n.setRenderTarget(I.map,_t),n.clear();else{_t===0&&(n.setRenderTarget(I.map),n.clear());let j=I.getViewport(_t);o.set(r.x*j.x,r.y*j.y,r.x*j.z,r.y*j.w),O.viewport(o)}i=I.getFrustum(_t),M(p,v,Nt,U,at,this.type)}I.isPointLightShadow!==!0&&this.type===hr&&x(I,v),I.needsUpdate=!1}g=this.type,m.needsUpdate=!1,n.setRenderTarget(A,E,R)};function x(T,p){let v=t.update(S);u.defines.VSM_SAMPLES!==T.blurSamples&&(u.defines.VSM_SAMPLES=T.blurSamples,d.defines.VSM_SAMPLES=T.blurSamples,u.needsUpdate=!0,d.needsUpdate=!0),T.mapPass===null?T.mapPass=new Rn(s.x,s.y,{format:ns,type:Jn}):(T.mapPass.width!==T.map.width||T.mapPass.height!==T.map.height)&&T.mapPass.setSize(T.map.width,T.map.height),u.uniforms.shadow_pass.value=T.map.depthTexture,u.uniforms.resolution.value.set(T.map.width,T.map.height),u.uniforms.radius.value=T.radius,n.setRenderTarget(T.mapPass),n.clear(),n.renderBufferDirect(p,null,v,u,S,null),d.uniforms.shadow_pass.value=T.mapPass.texture,d.uniforms.resolution.value.set(T.map.width,T.map.height),d.uniforms.radius.value=T.radius,n.setRenderTarget(T.map),n.clear(),n.renderBufferDirect(p,null,v,d,S,null)}function w(T,p,v,A){let E=null,R=v.isPointLight===!0?T.customDistanceMaterial:T.customDepthMaterial;if(R!==void 0)E=R;else if(E=v.isPointLight===!0?l:a,n.localClippingEnabled&&p.clipShadows===!0&&Array.isArray(p.clippingPlanes)&&p.clippingPlanes.length!==0||p.displacementMap&&p.displacementScale!==0||p.alphaMap&&p.alphaTest>0||p.map&&p.alphaTest>0||p.alphaToCoverage===!0){let O=E.uuid,H=p.uuid,N=c[O];N===void 0&&(N={},c[O]=N);let D=N[H];D===void 0&&(D=E.clone(),N[H]=D,p.addEventListener("dispose",C)),E=D}if(E.visible=p.visible,E.wireframe=p.wireframe,A===hr?E.side=p.shadowSide!==null?p.shadowSide:p.side:E.side=p.shadowSide!==null?p.shadowSide:f[p.side],E.alphaMap=p.alphaMap,E.alphaTest=p.alphaToCoverage===!0?.5:p.alphaTest,E.map=p.map,E.clipShadows=p.clipShadows,E.clippingPlanes=p.clippingPlanes,E.clipIntersection=p.clipIntersection,E.displacementMap=p.displacementMap,E.displacementScale=p.displacementScale,E.displacementBias=p.displacementBias,E.wireframeLinewidth=p.wireframeLinewidth,E.linewidth=p.linewidth,v.isPointLight===!0&&E.isMeshDistanceMaterial===!0){let O=n.properties.get(E);O.light=v}return E}function M(T,p,v,A,E,R){if(T.visible===!1)return;if(T.layers.test(E)&&(T.isMesh||T.isLine||T.isPoints)&&(T.castShadow||T.receiveShadow&&R===hr)&&(!T.frustumCulled||T.intersectsFrustum(i))){T.modelViewMatrix.multiplyMatrices(v.matrixWorldInverse,T.matrixWorld);let N=t.update(T),D=T.material;if(Array.isArray(D)){let U=N.groups;for(let I=0,k=U.length;I<k;I++){let V=U[I],K=D[V.materialIndex];if(K&&K.visible){let at=w(T,K,A,R);T.onBeforeShadow(n,T,p,v,N,at,V),n.renderBufferDirect(v,null,N,at,T,V),T.onAfterShadow(n,T,p,v,N,at,V)}}}else if(D.visible){let U=w(T,D,A,R);T.onBeforeShadow(n,T,p,v,N,U,null),n.renderBufferDirect(v,null,N,U,T,null),T.onAfterShadow(n,T,p,v,N,U,null)}}let H=T.children;for(let N=0,D=H.length;N<D;N++)M(H[N],p,v,A,E,R)}function C(T){T.target.removeEventListener("dispose",C);for(let v in c){let A=c[v],E=T.target.uuid;E in A&&(A[E].dispose(),delete A[E])}}}function Uy(n,t){function e(){let F=!1,ot=new He,et=null,bt=new He(0,0,0,0);return{setMask:function(gt){et!==gt&&!F&&(n.colorMask(gt,gt,gt,gt),et=gt)},setLocked:function(gt){F=gt},setClear:function(gt,Mt,Gt,ie,pt){pt===!0&&(gt*=ie,Mt*=ie,Gt*=ie),ot.set(gt,Mt,Gt,ie),bt.equals(ot)===!1&&(n.clearColor(gt,Mt,Gt,ie),bt.copy(ot))},reset:function(){F=!1,et=null,bt.set(-1,0,0,0)}}}function i(){let F=!1,ot=!1,et=null,bt=null,gt=null;return{setReversed:function(Mt){if(ot!==Mt){let Gt=t.get("EXT_clip_control");Mt?Gt.clipControlEXT(Gt.LOWER_LEFT_EXT,Gt.ZERO_TO_ONE_EXT):Gt.clipControlEXT(Gt.LOWER_LEFT_EXT,Gt.NEGATIVE_ONE_TO_ONE_EXT),ot=Mt;let ie=gt;gt=null,this.setClear(ie)}},getReversed:function(){return ot},setTest:function(Mt){Mt?Et(n.DEPTH_TEST):Ot(n.DEPTH_TEST)},setMask:function(Mt){et!==Mt&&!F&&(n.depthMask(Mt),et=Mt)},setFunc:function(Mt){if(ot&&(Mt=rd[Mt]),bt!==Mt){switch(Mt){case Ta:n.depthFunc(n.NEVER);break;case Ea:n.depthFunc(n.ALWAYS);break;case Aa:n.depthFunc(n.LESS);break;case js:n.depthFunc(n.LEQUAL);break;case Ra:n.depthFunc(n.EQUAL);break;case Ca:n.depthFunc(n.GEQUAL);break;case Pa:n.depthFunc(n.GREATER);break;case Ia:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}bt=Mt}},setLocked:function(Mt){F=Mt},setClear:function(Mt){gt!==Mt&&(gt=Mt,ot&&(Mt=1-Mt),n.clearDepth(Mt))},reset:function(){F=!1,et=null,bt=null,gt=null,ot=!1}}}function s(){let F=!1,ot=null,et=null,bt=null,gt=null,Mt=null,Gt=null,ie=null,pt=null;return{setTest:function(Xt){F||(Xt?Et(n.STENCIL_TEST):Ot(n.STENCIL_TEST))},setMask:function(Xt){ot!==Xt&&!F&&(n.stencilMask(Xt),ot=Xt)},setFunc:function(Xt,Kt,P){(et!==Xt||bt!==Kt||gt!==P)&&(n.stencilFunc(Xt,Kt,P),et=Xt,bt=Kt,gt=P)},setOp:function(Xt,Kt,P){(Mt!==Xt||Gt!==Kt||ie!==P)&&(n.stencilOp(Xt,Kt,P),Mt=Xt,Gt=Kt,ie=P)},setLocked:function(Xt){F=Xt},setClear:function(Xt){pt!==Xt&&(n.clearStencil(Xt),pt=Xt)},reset:function(){F=!1,ot=null,et=null,bt=null,gt=null,Mt=null,Gt=null,ie=null,pt=null}}}let r=new e,o=new i,a=new s,l={},c=new WeakMap,h={},f={},u={},d=new WeakMap,_=[],S=null,m=!1,g=null,x=null,w=null,M=null,C=null,T=null,p=null,v=new ce(0,0,0),A=0,E=!1,R=null,O=null,H=null,N=null,D=null,U=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),I=!1,k=0,V=n.getParameter(n.VERSION);V.indexOf("WebGL")!==-1?(k=parseFloat(/^WebGL (\d)/.exec(V)[1]),I=k>=1):V.indexOf("OpenGL ES")!==-1&&(k=parseFloat(/^OpenGL ES (\d)/.exec(V)[1]),I=k>=2);let K=null,at={},_t=n.getParameter(n.SCISSOR_BOX),Nt=n.getParameter(n.VIEWPORT),j=new He().fromArray(_t),wt=new He().fromArray(Nt);function It(F,ot,et,bt){let gt=new Uint8Array(4),Mt=n.createTexture();n.bindTexture(F,Mt),n.texParameteri(F,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(F,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let Gt=0;Gt<et;Gt++)F===n.TEXTURE_3D||F===n.TEXTURE_2D_ARRAY?n.texImage3D(ot,0,n.RGBA,1,1,bt,0,n.RGBA,n.UNSIGNED_BYTE,gt):n.texImage2D(ot+Gt,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,gt);return Mt}let Vt={};Vt[n.TEXTURE_2D]=It(n.TEXTURE_2D,n.TEXTURE_2D,1),Vt[n.TEXTURE_CUBE_MAP]=It(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),Vt[n.TEXTURE_2D_ARRAY]=It(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),Vt[n.TEXTURE_3D]=It(n.TEXTURE_3D,n.TEXTURE_3D,1,1),r.setClear(0,0,0,1),o.setClear(1),a.setClear(0),Et(n.DEPTH_TEST),o.setFunc(js),Pt(!1),yt(xh),Et(n.CULL_FACE),ht(bs);function Et(F){h[F]!==!0&&(n.enable(F),h[F]=!0)}function Ot(F){h[F]!==!1&&(n.disable(F),h[F]=!1)}function xe(F,ot){return u[F]!==ot?(n.bindFramebuffer(F,ot),u[F]=ot,F===n.DRAW_FRAMEBUFFER&&(u[n.FRAMEBUFFER]=ot),F===n.FRAMEBUFFER&&(u[n.DRAW_FRAMEBUFFER]=ot),!0):!1}function $t(F,ot){let et=_,bt=!1;if(F){et=d.get(ot),et===void 0&&(et=[],d.set(ot,et));let gt=F.textures;if(et.length!==gt.length||et[0]!==n.COLOR_ATTACHMENT0){for(let Mt=0,Gt=gt.length;Mt<Gt;Mt++)et[Mt]=n.COLOR_ATTACHMENT0+Mt;et.length=gt.length,bt=!0}}else et[0]!==n.BACK&&(et[0]=n.BACK,bt=!0);bt&&n.drawBuffers(et)}function te(F){return S!==F?(n.useProgram(F),S=F,!0):!1}let ue={[ws]:n.FUNC_ADD,[Af]:n.FUNC_SUBTRACT,[Rf]:n.FUNC_REVERSE_SUBTRACT};ue[Cf]=n.MIN,ue[Pf]=n.MAX;let lt={[If]:n.ZERO,[Lf]:n.ONE,[Df]:n.SRC_COLOR,[Sh]:n.SRC_ALPHA,[kf]:n.SRC_ALPHA_SATURATE,[Of]:n.DST_COLOR,[Uf]:n.DST_ALPHA,[Nf]:n.ONE_MINUS_SRC_COLOR,[bh]:n.ONE_MINUS_SRC_ALPHA,[Bf]:n.ONE_MINUS_DST_COLOR,[Ff]:n.ONE_MINUS_DST_ALPHA,[zf]:n.CONSTANT_COLOR,[Hf]:n.ONE_MINUS_CONSTANT_COLOR,[Gf]:n.CONSTANT_ALPHA,[Vf]:n.ONE_MINUS_CONSTANT_ALPHA};function ht(F,ot,et,bt,gt,Mt,Gt,ie,pt,Xt){if(F===bs){m===!0&&(Ot(n.BLEND),m=!1);return}if(m===!1&&(Et(n.BLEND),m=!0),F!==Ef){if(F!==g||Xt!==E){if((x!==ws||C!==ws)&&(n.blendEquation(n.FUNC_ADD),x=ws,C=ws),Xt)switch(F){case ur:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case yh:n.blendFunc(n.ONE,n.ONE);break;case vh:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Mh:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:ne("WebGLState: Invalid blending: ",F);break}else switch(F){case ur:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case yh:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case vh:ne("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case Mh:ne("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:ne("WebGLState: Invalid blending: ",F);break}w=null,M=null,T=null,p=null,v.set(0,0,0),A=0,g=F,E=Xt}return}gt=gt||ot,Mt=Mt||et,Gt=Gt||bt,(ot!==x||gt!==C)&&(n.blendEquationSeparate(ue[ot],ue[gt]),x=ot,C=gt),(et!==w||bt!==M||Mt!==T||Gt!==p)&&(n.blendFuncSeparate(lt[et],lt[bt],lt[Mt],lt[Gt]),w=et,M=bt,T=Mt,p=Gt),(ie.equals(v)===!1||pt!==A)&&(n.blendColor(ie.r,ie.g,ie.b,pt),v.copy(ie),A=pt),g=F,E=!1}function ft(F,ot){F.side===In?Ot(n.CULL_FACE):Et(n.CULL_FACE);let et=F.side===ln;ot&&(et=!et),Pt(et),F.blending===ur&&F.transparent===!1?ht(bs):ht(F.blending,F.blendEquation,F.blendSrc,F.blendDst,F.blendEquationAlpha,F.blendSrcAlpha,F.blendDstAlpha,F.blendColor,F.blendAlpha,F.premultipliedAlpha),o.setFunc(F.depthFunc),o.setTest(F.depthTest),o.setMask(F.depthWrite),r.setMask(F.colorWrite);let bt=F.stencilWrite;a.setTest(bt),bt&&(a.setMask(F.stencilWriteMask),a.setFunc(F.stencilFunc,F.stencilRef,F.stencilFuncMask),a.setOp(F.stencilFail,F.stencilZFail,F.stencilZPass)),Bt(F.polygonOffset,F.polygonOffsetFactor,F.polygonOffsetUnits),F.alphaToCoverage===!0?Et(n.SAMPLE_ALPHA_TO_COVERAGE):Ot(n.SAMPLE_ALPHA_TO_COVERAGE)}function Pt(F){R!==F&&(F?n.frontFace(n.CW):n.frontFace(n.CCW),R=F)}function yt(F){F!==bf?(Et(n.CULL_FACE),F!==O&&(F===xh?n.cullFace(n.BACK):F===wf?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):Ot(n.CULL_FACE),O=F}function ee(F){F!==H&&(I&&n.lineWidth(F),H=F)}function Bt(F,ot,et){F?(Et(n.POLYGON_OFFSET_FILL),(N!==ot||D!==et)&&(N=ot,D=et,o.getReversed()&&(ot=-ot,et=-et),n.polygonOffset(ot,et))):Ot(n.POLYGON_OFFSET_FILL)}function fe(F){F?Et(n.SCISSOR_TEST):Ot(n.SCISSOR_TEST)}function Zt(F){F===void 0&&(F=n.TEXTURE0+U-1),K!==F&&(n.activeTexture(F),K=F)}function ye(F,ot,et){et===void 0&&(K===null?et=n.TEXTURE0+U-1:et=K);let bt=at[et];bt===void 0&&(bt={type:void 0,texture:void 0},at[et]=bt),(bt.type!==F||bt.texture!==ot)&&(K!==et&&(n.activeTexture(et),K=et),n.bindTexture(F,ot||Vt[F]),bt.type=F,bt.texture=ot)}function z(){let F=at[K];F!==void 0&&F.type!==void 0&&(n.bindTexture(F.type,null),F.type=void 0,F.texture=void 0)}function se(){try{n.compressedTexImage2D(...arguments)}catch(F){ne("WebGLState:",F)}}function de(){try{n.compressedTexImage3D(...arguments)}catch(F){ne("WebGLState:",F)}}function we(){try{n.texSubImage2D(...arguments)}catch(F){ne("WebGLState:",F)}}function At(){try{n.texSubImage3D(...arguments)}catch(F){ne("WebGLState:",F)}}function Ne(){try{n.compressedTexSubImage2D(...arguments)}catch(F){ne("WebGLState:",F)}}function Wt(){try{n.compressedTexSubImage3D(...arguments)}catch(F){ne("WebGLState:",F)}}function Jt(){try{n.texStorage2D(...arguments)}catch(F){ne("WebGLState:",F)}}function L(){try{n.texStorage3D(...arguments)}catch(F){ne("WebGLState:",F)}}function y(){try{n.texImage2D(...arguments)}catch(F){ne("WebGLState:",F)}}function Y(){try{n.texImage3D(...arguments)}catch(F){ne("WebGLState:",F)}}function dt(F){return f[F]!==void 0?f[F]:n.getParameter(F)}function rt(F,ot){f[F]!==ot&&(n.pixelStorei(F,ot),f[F]=ot)}function St(F){j.equals(F)===!1&&(n.scissor(F.x,F.y,F.z,F.w),j.copy(F))}function ct(F){wt.equals(F)===!1&&(n.viewport(F.x,F.y,F.z,F.w),wt.copy(F))}function it(F,ot){let et=c.get(ot);et===void 0&&(et=new WeakMap,c.set(ot,et));let bt=et.get(F);bt===void 0&&(bt=n.getUniformBlockIndex(ot,F.name),n.uniformBlockBinding(ot,bt,bt),et.set(F,bt))}function st(F,ot,et){let gt=c.get(ot).get(F);l[gt]!==et&&(n.bindBufferBase(n.UNIFORM_BUFFER,gt,et),l[gt]=et)}function vt(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),o.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),h={},f={},K=null,at={},u={},l={},d=new WeakMap,_=[],S=null,m=!1,g=null,x=null,w=null,M=null,C=null,T=null,p=null,v=new ce(0,0,0),A=0,E=!1,R=null,O=null,H=null,N=null,D=null,j.set(0,0,n.canvas.width,n.canvas.height),wt.set(0,0,n.canvas.width,n.canvas.height),r.reset(),o.reset(),a.reset()}return{buffers:{color:r,depth:o,stencil:a},enable:Et,disable:Ot,bindFramebuffer:xe,drawBuffers:$t,useProgram:te,setBlending:ht,setMaterial:ft,setFlipSided:Pt,setCullFace:yt,setLineWidth:ee,setPolygonOffset:Bt,setScissorTest:fe,activeTexture:Zt,bindTexture:ye,unbindTexture:z,compressedTexImage2D:se,compressedTexImage3D:de,texImage2D:y,texImage3D:Y,pixelStorei:rt,getParameter:dt,updateUBOMapping:it,uniformBlockBinding:st,texStorage2D:Jt,texStorage3D:L,texSubImage2D:we,texSubImage3D:At,compressedTexSubImage2D:Ne,compressedTexSubImage3D:Wt,scissor:St,viewport:ct,reset:vt}}function Fy(n,t,e,i,s,r,o){let a=t.has("WEBGL_multisampled_render_to_texture")?t.get("WEBGL_multisampled_render_to_texture"):null,l=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),c=new xt,h=new WeakMap,f=new Set,u,d=new WeakMap,_=new Set,S=new FinalizationRegistry(L=>_.delete(L)),m=!1;try{m=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function g(L,y){return m?new OffscreenCanvas(L,y):Gr("canvas")}function x(L,y,Y){let dt=1,rt=Jt(L);if((rt.width>Y||rt.height>Y)&&(dt=Y/Math.max(rt.width,rt.height)),dt<1)if(typeof HTMLImageElement<"u"&&L instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&L instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&L instanceof ImageBitmap||typeof VideoFrame<"u"&&L instanceof VideoFrame){let St=Math.floor(dt*rt.width),ct=Math.floor(dt*rt.height);u===void 0&&(u=g(St,ct));let it=y?g(St,ct):u;return it.width=St,it.height=ct,it.getContext("2d").drawImage(L,0,0,St,ct),jt("WebGLRenderer: Texture has been resized from ("+rt.width+"x"+rt.height+") to ("+St+"x"+ct+")."),it}else return"data"in L&&jt("WebGLRenderer: Image in DataTexture is too big ("+rt.width+"x"+rt.height+")."),L;return L}function w(L){return L.generateMipmaps}function M(L){n.generateMipmap(L)}function C(L){return L.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:L.isWebGL3DRenderTarget?n.TEXTURE_3D:L.isWebGLArrayRenderTarget||L.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function T(L,y,Y,dt,rt,St=!1){if(L!==null){if(n[L]!==void 0)return n[L];jt("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+L+"'")}let ct;dt&&(ct=t.get("EXT_texture_norm16"),ct||jt("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let it=y;if(y===n.RED&&(Y===n.FLOAT&&(it=n.R32F),Y===n.HALF_FLOAT&&(it=n.R16F),Y===n.UNSIGNED_BYTE&&(it=n.R8),Y===n.UNSIGNED_SHORT&&ct&&(it=ct.R16_EXT),Y===n.SHORT&&ct&&(it=ct.R16_SNORM_EXT)),y===n.RED_INTEGER&&(Y===n.UNSIGNED_BYTE&&(it=n.R8UI),Y===n.UNSIGNED_SHORT&&(it=n.R16UI),Y===n.UNSIGNED_INT&&(it=n.R32UI),Y===n.BYTE&&(it=n.R8I),Y===n.SHORT&&(it=n.R16I),Y===n.INT&&(it=n.R32I)),y===n.RG&&(Y===n.FLOAT&&(it=n.RG32F),Y===n.HALF_FLOAT&&(it=n.RG16F),Y===n.UNSIGNED_BYTE&&(it=n.RG8),Y===n.UNSIGNED_SHORT&&ct&&(it=ct.RG16_EXT),Y===n.SHORT&&ct&&(it=ct.RG16_SNORM_EXT)),y===n.RG_INTEGER&&(Y===n.UNSIGNED_BYTE&&(it=n.RG8UI),Y===n.UNSIGNED_SHORT&&(it=n.RG16UI),Y===n.UNSIGNED_INT&&(it=n.RG32UI),Y===n.BYTE&&(it=n.RG8I),Y===n.SHORT&&(it=n.RG16I),Y===n.INT&&(it=n.RG32I)),y===n.RGB_INTEGER&&(Y===n.UNSIGNED_BYTE&&(it=n.RGB8UI),Y===n.UNSIGNED_SHORT&&(it=n.RGB16UI),Y===n.UNSIGNED_INT&&(it=n.RGB32UI),Y===n.BYTE&&(it=n.RGB8I),Y===n.SHORT&&(it=n.RGB16I),Y===n.INT&&(it=n.RGB32I)),y===n.RGBA_INTEGER&&(Y===n.UNSIGNED_BYTE&&(it=n.RGBA8UI),Y===n.UNSIGNED_SHORT&&(it=n.RGBA16UI),Y===n.UNSIGNED_INT&&(it=n.RGBA32UI),Y===n.BYTE&&(it=n.RGBA8I),Y===n.SHORT&&(it=n.RGBA16I),Y===n.INT&&(it=n.RGBA32I)),y===n.RGB&&(Y===n.UNSIGNED_SHORT&&ct&&(it=ct.RGB16_EXT),Y===n.SHORT&&ct&&(it=ct.RGB16_SNORM_EXT),Y===n.UNSIGNED_INT_5_9_9_9_REV&&(it=n.RGB9_E5),Y===n.UNSIGNED_INT_10F_11F_11F_REV&&(it=n.R11F_G11F_B10F)),y===n.RGBA){let st=St?Hr:be.getTransfer(rt);Y===n.FLOAT&&(it=n.RGBA32F),Y===n.HALF_FLOAT&&(it=n.RGBA16F),Y===n.UNSIGNED_BYTE&&(it=st===Le?n.SRGB8_ALPHA8:n.RGBA8),Y===n.UNSIGNED_SHORT&&ct&&(it=ct.RGBA16_EXT),Y===n.SHORT&&ct&&(it=ct.RGBA16_SNORM_EXT),Y===n.UNSIGNED_SHORT_4_4_4_4&&(it=n.RGBA4),Y===n.UNSIGNED_SHORT_5_5_5_1&&(it=n.RGB5_A1)}return(it===n.R16F||it===n.R32F||it===n.RG16F||it===n.RG32F||it===n.RGBA16F||it===n.RGBA32F)&&t.get("EXT_color_buffer_float"),it}function p(L,y){let Y;return L?y===null||y===Zn||y===Es?Y=n.DEPTH24_STENCIL8:y===zn?Y=n.DEPTH32F_STENCIL8:y===dr&&(Y=n.DEPTH24_STENCIL8,jt("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):y===null||y===Zn||y===Es?Y=n.DEPTH_COMPONENT24:y===zn?Y=n.DEPTH_COMPONENT32F:y===dr&&(Y=n.DEPTH_COMPONENT16),Y}function v(L,y){return w(L)===!0||L.isFramebufferTexture&&L.minFilter!==nn&&L.minFilter!==yn?Math.log2(Math.max(y.width,y.height))+1:L.mipmaps.length>0?L.mipmaps.length:L.isCompressedTexture&&Array.isArray(L.image)?y.mipmaps.length:1}function A(L){let y=new WeakRef(L);i.get(L).__ref=y,_.add(y),S.register(L,y,y)}function E(L){let y=i.get(L).__ref;y!==void 0&&(_.delete(y),S.unregister(y))}function R(L){H(L.target)}function O(L){N(L.target)}function H(L){L.removeEventListener("dispose",R),E(L),U(L),L.isVideoTexture&&h.delete(L),L.isHTMLTexture&&f.delete(L)}function N(L){L.removeEventListener("dispose",O),E(L),k(L)}function D(){for(let L of _){let y=L.deref();y!==void 0&&(y.isRenderTarget===!0?N(y):H(y))}_.clear(),f.clear()}function U(L){let y=i.get(L);if(y.__webglInit===void 0)return;let Y=L.source,dt=d.get(Y);if(dt){let rt=dt[y.__cacheKey];rt.usedTimes--,rt.usedTimes===0&&I(L),Object.keys(dt).length===0&&d.delete(Y)}i.remove(L)}function I(L){let y=i.get(L);n.deleteTexture(y.__webglTexture);let Y=L.source,dt=d.get(Y);delete dt[y.__cacheKey],o.memory.textures--}function k(L){let y=i.get(L);y.__depthDisposeCallback&&y.__depthDisposeCallback();let Y=L.depthTexture;if(Y&&Y.renderTarget===L&&H(Y),L.isWebGLCubeRenderTarget)for(let rt=0;rt<6;rt++){if(Array.isArray(y.__webglFramebuffer[rt]))for(let St=0;St<y.__webglFramebuffer[rt].length;St++)n.deleteFramebuffer(y.__webglFramebuffer[rt][St]);else n.deleteFramebuffer(y.__webglFramebuffer[rt]);y.__webglDepthbuffer&&n.deleteRenderbuffer(y.__webglDepthbuffer[rt])}else{if(Array.isArray(y.__webglFramebuffer))for(let rt=0;rt<y.__webglFramebuffer.length;rt++)n.deleteFramebuffer(y.__webglFramebuffer[rt]);else n.deleteFramebuffer(y.__webglFramebuffer);if(y.__webglDepthbuffer&&n.deleteRenderbuffer(y.__webglDepthbuffer),y.__webglMultisampledFramebuffer&&n.deleteFramebuffer(y.__webglMultisampledFramebuffer),y.__webglColorRenderbuffer)for(let rt=0;rt<y.__webglColorRenderbuffer.length;rt++)y.__webglColorRenderbuffer[rt]&&n.deleteRenderbuffer(y.__webglColorRenderbuffer[rt]);y.__webglDepthRenderbuffer&&n.deleteRenderbuffer(y.__webglDepthRenderbuffer)}let dt=L.textures;for(let rt=0,St=dt.length;rt<St;rt++){let ct=i.get(dt[rt]);ct.__webglTexture&&(n.deleteTexture(ct.__webglTexture),o.memory.textures--),i.remove(dt[rt])}i.remove(L)}let V=0;function K(){V=0}function at(){return V}function _t(L){V=L}function Nt(){let L=V;return L>=s.maxTextures&&jt("WebGLTextures: Trying to use "+(L+1)+" texture units while this GPU supports only "+s.maxTextures),V+=1,L}function j(L){let y=[];return y.push(L.wrapS),y.push(L.wrapT),y.push(L.wrapR||0),y.push(L.magFilter),y.push(L.minFilter),y.push(L.anisotropy),y.push(L.internalFormat),y.push(L.format),y.push(L.type),y.push(L.generateMipmaps),y.push(L.mipmapsAutoUpdate),y.push(L.premultiplyAlpha),y.push(L.flipY),y.push(L.unpackAlignment),y.push(L.colorSpace),y.join()}function wt(L,y){let Y=i.get(L);if(L.isVideoTexture&&Ne(L),L.isRenderTargetTexture===!1&&L.isExternalTexture!==!0&&L.version>0&&Y.__version!==L.version){let dt=L.image;if(dt===null)jt("WebGLRenderer: Texture marked for update but no image data found.");else if(dt.complete===!1)jt("WebGLRenderer: Texture marked for update but image is incomplete");else{ft(Y,L,y);return}}else L.isExternalTexture&&(Y.__webglTexture=L.sourceTexture?L.sourceTexture:null);e.bindTexture(n.TEXTURE_2D,Y.__webglTexture,n.TEXTURE0+y)}function It(L,y){let Y=i.get(L);if(L.isRenderTargetTexture===!1&&L.version>0&&Y.__version!==L.version){ft(Y,L,y);return}else L.isExternalTexture&&(Y.__webglTexture=L.sourceTexture?L.sourceTexture:null);e.bindTexture(n.TEXTURE_2D_ARRAY,Y.__webglTexture,n.TEXTURE0+y)}function Vt(L,y){let Y=i.get(L);if(L.isRenderTargetTexture===!1&&L.version>0&&Y.__version!==L.version){ft(Y,L,y);return}e.bindTexture(n.TEXTURE_3D,Y.__webglTexture,n.TEXTURE0+y)}function Et(L,y){let Y=i.get(L);if(L.version>0&&Y.__version!==L.version){Pt(Y,L,y);return}e.bindTexture(n.TEXTURE_CUBE_MAP,Y.__webglTexture,n.TEXTURE0+y)}let Ot={[tr]:n.REPEAT,[oi]:n.CLAMP_TO_EDGE,[La]:n.MIRRORED_REPEAT},xe={[nn]:n.NEAREST,[qf]:n.NEAREST_MIPMAP_NEAREST,[bo]:n.NEAREST_MIPMAP_LINEAR,[yn]:n.LINEAR,[cl]:n.LINEAR_MIPMAP_NEAREST,[Pi]:n.LINEAR_MIPMAP_LINEAR},$t={[Jf]:n.NEVER,[kh]:n.ALWAYS,[Kf]:n.LESS,[Oh]:n.LEQUAL,[Qf]:n.EQUAL,[Bh]:n.GEQUAL,[jf]:n.GREATER,[td]:n.NOTEQUAL};function te(L,y){if(y.type===zn&&t.has("OES_texture_float_linear")===!1&&(y.magFilter===yn||y.magFilter===cl||y.magFilter===bo||y.magFilter===Pi||y.minFilter===yn||y.minFilter===cl||y.minFilter===bo||y.minFilter===Pi)&&jt("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(L,n.TEXTURE_WRAP_S,Ot[y.wrapS]),n.texParameteri(L,n.TEXTURE_WRAP_T,Ot[y.wrapT]),(L===n.TEXTURE_3D||L===n.TEXTURE_2D_ARRAY)&&n.texParameteri(L,n.TEXTURE_WRAP_R,Ot[y.wrapR]),n.texParameteri(L,n.TEXTURE_MAG_FILTER,xe[y.magFilter]),n.texParameteri(L,n.TEXTURE_MIN_FILTER,xe[y.minFilter]),y.compareFunction&&(n.texParameteri(L,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(L,n.TEXTURE_COMPARE_FUNC,$t[y.compareFunction])),t.has("EXT_texture_filter_anisotropic")===!0){if(y.magFilter===nn||y.minFilter!==bo&&y.minFilter!==Pi||y.type===zn&&t.has("OES_texture_float_linear")===!1)return;if(y.anisotropy>1||i.get(y).__currentAnisotropy){let Y=t.get("EXT_texture_filter_anisotropic");n.texParameterf(L,Y.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(y.anisotropy,s.getMaxAnisotropy())),i.get(y).__currentAnisotropy=y.anisotropy}}}function ue(L,y){let Y=!1;L.__webglInit===void 0&&(L.__webglInit=!0,y.addEventListener("dispose",R),A(y));let dt=y.source,rt=d.get(dt);rt===void 0&&(rt={},d.set(dt,rt));let St=j(y);if(St!==L.__cacheKey){rt[St]===void 0&&(rt[St]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,Y=!0),rt[St].usedTimes++;let ct=rt[L.__cacheKey];ct!==void 0&&(rt[L.__cacheKey].usedTimes--,ct.usedTimes===0&&I(y)),L.__cacheKey=St,L.__webglTexture=rt[St].texture}return Y}function lt(L,y,Y){return Math.floor(Math.floor(L/Y)/y)}function ht(L,y,Y,dt){let St=L.updateRanges;if(St.length===0)e.texSubImage2D(n.TEXTURE_2D,0,0,0,y.width,y.height,Y,dt,y.data);else{St.sort((F,ot)=>F.start-ot.start);let ct=0;for(let F=1;F<St.length;F++){let ot=St[ct],et=St[F],bt=ot.start+ot.count,gt=lt(et.start,y.width,4),Mt=lt(ot.start,y.width,4);et.start<=bt+1&&gt===Mt&&lt(et.start+et.count-1,y.width,4)===gt?ot.count=Math.max(ot.count,et.start+et.count-ot.start):(++ct,St[ct]=et)}St.length=ct+1;let it=e.getParameter(n.UNPACK_ROW_LENGTH),st=e.getParameter(n.UNPACK_SKIP_PIXELS),vt=e.getParameter(n.UNPACK_SKIP_ROWS);e.pixelStorei(n.UNPACK_ROW_LENGTH,y.width);for(let F=0,ot=St.length;F<ot;F++){let et=St[F],bt=Math.floor(et.start/4),gt=Math.ceil(et.count/4),Mt=bt%y.width,Gt=Math.floor(bt/y.width),ie=gt,pt=1;e.pixelStorei(n.UNPACK_SKIP_PIXELS,Mt),e.pixelStorei(n.UNPACK_SKIP_ROWS,Gt),e.texSubImage2D(n.TEXTURE_2D,0,Mt,Gt,ie,pt,Y,dt,y.data)}L.clearUpdateRanges(),e.pixelStorei(n.UNPACK_ROW_LENGTH,it),e.pixelStorei(n.UNPACK_SKIP_PIXELS,st),e.pixelStorei(n.UNPACK_SKIP_ROWS,vt)}}function ft(L,y,Y){let dt=n.TEXTURE_2D;(y.isDataArrayTexture||y.isCompressedArrayTexture)&&(dt=n.TEXTURE_2D_ARRAY),y.isData3DTexture&&(dt=n.TEXTURE_3D);let rt=ue(L,y),St=y.source;e.bindTexture(dt,L.__webglTexture,n.TEXTURE0+Y);let ct=i.get(St);if(St.version!==ct.__version||rt===!0){if(e.activeTexture(n.TEXTURE0+Y),(typeof ImageBitmap<"u"&&y.image instanceof ImageBitmap)===!1){let pt=be.getPrimaries(be.workingColorSpace),Xt=y.colorSpace===Li?null:be.getPrimaries(y.colorSpace),Kt=y.colorSpace===Li||pt===Xt?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,y.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,y.premultiplyAlpha),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,Kt)}e.pixelStorei(n.UNPACK_ALIGNMENT,y.unpackAlignment);let st=x(y.image,!1,s.maxTextureSize);st=Wt(y,st);let vt=r.convert(y.format,y.colorSpace),F=r.convert(y.type),ot=T(y.internalFormat,vt,F,y.normalized,y.colorSpace,y.isVideoTexture);te(dt,y);let et,bt=y.mipmaps,gt=y.isVideoTexture!==!0,Mt=ct.__version===void 0||rt===!0,Gt=St.dataReady,ie=v(y,st);if(y.isDepthTexture)ot=p(y.format===Ii,y.type),Mt&&(gt?e.texStorage2D(n.TEXTURE_2D,1,ot,st.width,st.height):e.texImage2D(n.TEXTURE_2D,0,ot,st.width,st.height,0,vt,F,null));else if(y.isDataTexture)if(bt.length>0){gt&&Mt&&e.texStorage2D(n.TEXTURE_2D,ie,ot,bt[0].width,bt[0].height);for(let pt=0,Xt=bt.length;pt<Xt;pt++)et=bt[pt],gt?Gt&&e.texSubImage2D(n.TEXTURE_2D,pt,0,0,et.width,et.height,vt,F,et.data):e.texImage2D(n.TEXTURE_2D,pt,ot,et.width,et.height,0,vt,F,et.data);y.generateMipmaps=!1}else gt?(Mt&&e.texStorage2D(n.TEXTURE_2D,ie,ot,st.width,st.height),Gt&&ht(y,st,vt,F)):e.texImage2D(n.TEXTURE_2D,0,ot,st.width,st.height,0,vt,F,st.data);else if(y.isCompressedTexture)if(y.isCompressedArrayTexture){gt&&Mt&&e.texStorage3D(n.TEXTURE_2D_ARRAY,ie,ot,bt[0].width,bt[0].height,st.depth);for(let pt=0,Xt=bt.length;pt<Xt;pt++)if(et=bt[pt],y.format!==Kn)if(vt!==null)if(gt){if(Gt)if(y.layerUpdates.size>0){let Kt=Yh(et.width,et.height,y.format,y.type);for(let P of y.layerUpdates){let X=et.data.subarray(P*Kt/et.data.BYTES_PER_ELEMENT,(P+1)*Kt/et.data.BYTES_PER_ELEMENT);e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,pt,0,0,P,et.width,et.height,1,vt,X)}}else e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,pt,0,0,0,et.width,et.height,st.depth,vt,et.data)}else e.compressedTexImage3D(n.TEXTURE_2D_ARRAY,pt,ot,et.width,et.height,st.depth,0,et.data,0,0);else jt("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else gt?Gt&&e.texSubImage3D(n.TEXTURE_2D_ARRAY,pt,0,0,0,et.width,et.height,st.depth,vt,F,et.data):e.texImage3D(n.TEXTURE_2D_ARRAY,pt,ot,et.width,et.height,st.depth,0,vt,F,et.data);y.layerUpdates.size>0&&y.clearLayerUpdates()}else{gt&&Mt&&e.texStorage2D(n.TEXTURE_2D,ie,ot,bt[0].width,bt[0].height);for(let pt=0,Xt=bt.length;pt<Xt;pt++)et=bt[pt],y.format!==Kn?vt!==null?gt?Gt&&e.compressedTexSubImage2D(n.TEXTURE_2D,pt,0,0,et.width,et.height,vt,et.data):e.compressedTexImage2D(n.TEXTURE_2D,pt,ot,et.width,et.height,0,et.data):jt("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):gt?Gt&&e.texSubImage2D(n.TEXTURE_2D,pt,0,0,et.width,et.height,vt,F,et.data):e.texImage2D(n.TEXTURE_2D,pt,ot,et.width,et.height,0,vt,F,et.data)}else if(y.isDataArrayTexture)if(gt){if(Mt&&e.texStorage3D(n.TEXTURE_2D_ARRAY,ie,ot,st.width,st.height,st.depth),Gt)if(y.layerUpdates.size>0){let pt=Yh(st.width,st.height,y.format,y.type);for(let Xt of y.layerUpdates){let Kt=st.data.subarray(Xt*pt/st.data.BYTES_PER_ELEMENT,(Xt+1)*pt/st.data.BYTES_PER_ELEMENT);e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,Xt,st.width,st.height,1,vt,F,Kt)}y.clearLayerUpdates()}else e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,st.width,st.height,st.depth,vt,F,st.data)}else e.texImage3D(n.TEXTURE_2D_ARRAY,0,ot,st.width,st.height,st.depth,0,vt,F,st.data);else if(y.isData3DTexture)gt?(Mt&&e.texStorage3D(n.TEXTURE_3D,ie,ot,st.width,st.height,st.depth),Gt&&e.texSubImage3D(n.TEXTURE_3D,0,0,0,0,st.width,st.height,st.depth,vt,F,st.data)):e.texImage3D(n.TEXTURE_3D,0,ot,st.width,st.height,st.depth,0,vt,F,st.data);else if(y.isFramebufferTexture){if(Mt)if(gt)e.texStorage2D(n.TEXTURE_2D,ie,ot,st.width,st.height);else{let pt=st.width,Xt=st.height;for(let Kt=0;Kt<ie;Kt++)e.texImage2D(n.TEXTURE_2D,Kt,ot,pt,Xt,0,vt,F,null),pt>>=1,Xt>>=1}}else if(y.isHTMLTexture){if("texElementImage2D"in n){let pt=n.canvas;if(pt.hasAttribute("layoutsubtree")||pt.setAttribute("layoutsubtree","true"),st.parentNode!==pt){pt.appendChild(st),f.add(y),pt.onpaint=Xt=>{let Kt=Xt.changedElements;for(let P of f)Kt.includes(P.image)&&(P.needsUpdate=!0)},pt.requestPaint();return}if(n.texElementImage2D.length===3)n.texElementImage2D(n.TEXTURE_2D,n.RGBA8,st);else{let Kt=n.RGBA,P=n.RGBA,X=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,0,Kt,P,X,st)}n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(bt.length>0){if(gt&&Mt){let pt=Jt(bt[0]);e.texStorage2D(n.TEXTURE_2D,ie,ot,pt.width,pt.height)}for(let pt=0,Xt=bt.length;pt<Xt;pt++)et=bt[pt],gt?Gt&&e.texSubImage2D(n.TEXTURE_2D,pt,0,0,vt,F,et):e.texImage2D(n.TEXTURE_2D,pt,ot,vt,F,et);y.generateMipmaps=!1}else if(gt){if(Mt){let pt=Jt(st);e.texStorage2D(n.TEXTURE_2D,ie,ot,pt.width,pt.height)}Gt&&e.texSubImage2D(n.TEXTURE_2D,0,0,0,vt,F,st)}else e.texImage2D(n.TEXTURE_2D,0,ot,vt,F,st);w(y)&&y.mipmapsAutoUpdate===!0&&M(dt),ct.__version=St.version,y.onUpdate&&y.onUpdate(y)}L.__version=y.version}function Pt(L,y,Y){if(y.image.length!==6)return;let dt=ue(L,y),rt=y.source;e.bindTexture(n.TEXTURE_CUBE_MAP,L.__webglTexture,n.TEXTURE0+Y);let St=i.get(rt);if(rt.version!==St.__version||dt===!0){e.activeTexture(n.TEXTURE0+Y);let ct=be.getPrimaries(be.workingColorSpace),it=y.colorSpace===Li?null:be.getPrimaries(y.colorSpace),st=y.colorSpace===Li||ct===it?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,y.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,y.premultiplyAlpha),e.pixelStorei(n.UNPACK_ALIGNMENT,y.unpackAlignment),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,st);let vt=y.isCompressedTexture||y.image[0].isCompressedTexture,F=y.image[0]&&y.image[0].isDataTexture,ot=[];for(let P=0;P<6;P++)!vt&&!F?ot[P]=x(y.image[P],!0,s.maxCubemapSize):ot[P]=F?y.image[P].image:y.image[P],ot[P]=Wt(y,ot[P]);let et=ot[0],bt=r.convert(y.format,y.colorSpace),gt=r.convert(y.type),Mt=T(y.internalFormat,bt,gt,y.normalized,y.colorSpace),Gt=y.isVideoTexture!==!0,ie=St.__version===void 0||dt===!0,pt=rt.dataReady,Xt=v(y,et);te(n.TEXTURE_CUBE_MAP,y);let Kt;if(y.isDepthTexture){if(Mt=p(y.format===Ii,y.type),ie)if(Gt)e.texStorage2D(n.TEXTURE_CUBE_MAP,1,Mt,et.width,et.height);else for(let P=0;P<6;P++)e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,0,Mt,et.width,et.height,0,bt,gt,null)}else if(vt){Gt&&ie&&e.texStorage2D(n.TEXTURE_CUBE_MAP,Xt,Mt,et.width,et.height);for(let P=0;P<6;P++){Kt=ot[P].mipmaps;for(let X=0;X<Kt.length;X++){let J=Kt[X];y.format!==Kn?bt!==null?Gt?pt&&e.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X,0,0,J.width,J.height,bt,J.data):e.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X,Mt,J.width,J.height,0,J.data):jt("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):Gt?pt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X,0,0,J.width,J.height,bt,gt,J.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X,Mt,J.width,J.height,0,bt,gt,J.data)}}}else{if(Kt=y.mipmaps,Gt&&ie){Kt.length>0&&Xt++;let P=Jt(ot[0]);e.texStorage2D(n.TEXTURE_CUBE_MAP,Xt,Mt,P.width,P.height)}for(let P=0;P<6;P++)if(F){Gt?pt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,0,0,0,ot[P].width,ot[P].height,bt,gt,ot[P].data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,0,Mt,ot[P].width,ot[P].height,0,bt,gt,ot[P].data);for(let X=0;X<Kt.length;X++){let mt=Kt[X].image[P].image;Gt?pt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X+1,0,0,mt.width,mt.height,bt,gt,mt.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X+1,Mt,mt.width,mt.height,0,bt,gt,mt.data)}}else{Gt?pt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,0,0,0,bt,gt,ot[P]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,0,Mt,bt,gt,ot[P]);for(let X=0;X<Kt.length;X++){let J=Kt[X];Gt?pt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X+1,0,0,bt,gt,J.image[P]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+P,X+1,Mt,bt,gt,J.image[P])}}}w(y)&&y.mipmapsAutoUpdate===!0&&M(n.TEXTURE_CUBE_MAP),St.__version=rt.version,y.onUpdate&&y.onUpdate(y)}L.__version=y.version}function yt(L,y,Y,dt,rt,St){let ct=r.convert(Y.format,Y.colorSpace),it=r.convert(Y.type),st=T(Y.internalFormat,ct,it,Y.normalized,Y.colorSpace),vt=i.get(y),F=i.get(Y);if(F.__renderTarget=y,!vt.__hasExternalTextures){let ot=Math.max(1,y.width>>St),et=Math.max(1,y.height>>St);rt===n.TEXTURE_3D||rt===n.TEXTURE_2D_ARRAY?e.texImage3D(rt,St,st,ot,et,y.depth,0,ct,it,null):e.texImage2D(rt,St,st,ot,et,0,ct,it,null)}e.bindFramebuffer(n.FRAMEBUFFER,L),At(y)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,dt,rt,F.__webglTexture,0,we(y)):(rt===n.TEXTURE_2D||rt>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&rt<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,dt,rt,F.__webglTexture,St),e.bindFramebuffer(n.FRAMEBUFFER,null)}function ee(L,y,Y){if(n.bindRenderbuffer(n.RENDERBUFFER,L),y.depthBuffer){let dt=y.depthTexture,rt=dt&&dt.isDepthTexture?dt.type:null,St=p(y.stencilBuffer,rt),ct=y.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;At(y)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,we(y),St,y.width,y.height):Y?n.renderbufferStorageMultisample(n.RENDERBUFFER,we(y),St,y.width,y.height):n.renderbufferStorage(n.RENDERBUFFER,St,y.width,y.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,ct,n.RENDERBUFFER,L)}else{let dt=y.textures;for(let rt=0;rt<dt.length;rt++){let St=dt[rt],ct=r.convert(St.format,St.colorSpace),it=r.convert(St.type),st=T(St.internalFormat,ct,it,St.normalized,St.colorSpace);At(y)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,we(y),st,y.width,y.height):Y?n.renderbufferStorageMultisample(n.RENDERBUFFER,we(y),st,y.width,y.height):n.renderbufferStorage(n.RENDERBUFFER,st,y.width,y.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function Bt(L,y,Y){let dt=y.isWebGLCubeRenderTarget===!0;if(e.bindFramebuffer(n.FRAMEBUFFER,L),!(y.depthTexture&&y.depthTexture.isDepthTexture))throw new Error("THREE.WebGLTextures: renderTarget.depthTexture must be an instance of THREE.DepthTexture.");let rt=i.get(y.depthTexture);rt.__renderTarget=y;let St=dt?y.depthTexture.image[0]:y.depthTexture.image;(!rt.__webglTexture||St.width!==y.width||St.height!==y.height)&&(St.width=y.width,St.height=y.height,y.depthTexture.needsUpdate=!0),dt?Et(y.depthTexture,0):wt(y.depthTexture,0);let ct=rt.__webglTexture,it=we(y),st=dt?n.TEXTURE_CUBE_MAP_POSITIVE_X+Y:n.TEXTURE_2D,vt=y.depthTexture.format===Ii?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(y.depthTexture.format===Ei)At(y)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,vt,st,ct,0,it):n.framebufferTexture2D(n.FRAMEBUFFER,vt,st,ct,0);else if(y.depthTexture.format===Ii)At(y)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,vt,st,ct,0,it):n.framebufferTexture2D(n.FRAMEBUFFER,vt,st,ct,0);else throw new Error("THREE.WebGLTextures: Unknown depthTexture format.")}function fe(L){let y=i.get(L),Y=L.isWebGLCubeRenderTarget===!0;if(y.__boundDepthTexture!==L.depthTexture){let dt=L.depthTexture;if(y.__depthDisposeCallback&&y.__depthDisposeCallback(),dt){let rt=()=>{delete y.__boundDepthTexture,delete y.__depthDisposeCallback,dt.removeEventListener("dispose",rt)};dt.addEventListener("dispose",rt),y.__depthDisposeCallback=rt}y.__boundDepthTexture=dt}if(L.depthTexture&&!y.__autoAllocateDepthBuffer)if(Y)for(let dt=0;dt<6;dt++)Bt(y.__webglFramebuffer[dt],L,dt);else L.texture.mipmaps.length>0?Bt(y.__webglFramebuffer[0],L,0):Bt(y.__webglFramebuffer,L,0);else if(Y){y.__webglDepthbuffer=[];for(let dt=0;dt<6;dt++)if(e.bindFramebuffer(n.FRAMEBUFFER,y.__webglFramebuffer[dt]),y.__webglDepthbuffer[dt]===void 0)y.__webglDepthbuffer[dt]=n.createRenderbuffer(),ee(y.__webglDepthbuffer[dt],L,!1);else{let rt=L.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,St=y.__webglDepthbuffer[dt];n.bindRenderbuffer(n.RENDERBUFFER,St),n.framebufferRenderbuffer(n.FRAMEBUFFER,rt,n.RENDERBUFFER,St)}}else if(L.texture.mipmaps.length>0?e.bindFramebuffer(n.FRAMEBUFFER,y.__webglFramebuffer[0]):e.bindFramebuffer(n.FRAMEBUFFER,y.__webglFramebuffer),y.__webglDepthbuffer===void 0)y.__webglDepthbuffer=n.createRenderbuffer(),ee(y.__webglDepthbuffer,L,!1);else{let rt=L.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,St=y.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,St),n.framebufferRenderbuffer(n.FRAMEBUFFER,rt,n.RENDERBUFFER,St)}e.bindFramebuffer(n.FRAMEBUFFER,null)}function Zt(L,y,Y){let dt=i.get(L);y!==void 0&&yt(dt.__webglFramebuffer,L,L.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),Y!==void 0&&fe(L)}function ye(L){let y=L.texture,Y=i.get(L),dt=i.get(y);L.addEventListener("dispose",O),A(L);let rt=L.textures,St=L.isWebGLCubeRenderTarget===!0,ct=rt.length>1;if(ct||(dt.__webglTexture===void 0&&(dt.__webglTexture=n.createTexture()),dt.__version=y.version,o.memory.textures++),St){Y.__webglFramebuffer=[];for(let it=0;it<6;it++)if(y.mipmaps.length>0){Y.__webglFramebuffer[it]=[];for(let st=0;st<y.mipmaps.length;st++)Y.__webglFramebuffer[it][st]=n.createFramebuffer()}else Y.__webglFramebuffer[it]=n.createFramebuffer()}else{if(y.mipmaps.length>0){Y.__webglFramebuffer=[];for(let it=0;it<y.mipmaps.length;it++)Y.__webglFramebuffer[it]=n.createFramebuffer()}else Y.__webglFramebuffer=n.createFramebuffer();if(ct)for(let it=0,st=rt.length;it<st;it++){let vt=i.get(rt[it]);vt.__webglTexture===void 0&&(vt.__webglTexture=n.createTexture(),o.memory.textures++)}if(L.samples>0&&At(L)===!1){Y.__webglMultisampledFramebuffer=n.createFramebuffer(),Y.__webglColorRenderbuffer=[],e.bindFramebuffer(n.FRAMEBUFFER,Y.__webglMultisampledFramebuffer);for(let it=0;it<rt.length;it++){let st=rt[it];Y.__webglColorRenderbuffer[it]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,Y.__webglColorRenderbuffer[it]);let vt=r.convert(st.format,st.colorSpace),F=r.convert(st.type),ot=T(st.internalFormat,vt,F,st.normalized,st.colorSpace,L.isXRRenderTarget===!0),et=we(L);n.renderbufferStorageMultisample(n.RENDERBUFFER,et,ot,L.width,L.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+it,n.RENDERBUFFER,Y.__webglColorRenderbuffer[it])}n.bindRenderbuffer(n.RENDERBUFFER,null),L.depthBuffer&&(Y.__webglDepthRenderbuffer=n.createRenderbuffer(),ee(Y.__webglDepthRenderbuffer,L,!0)),e.bindFramebuffer(n.FRAMEBUFFER,null)}}if(St){e.bindTexture(n.TEXTURE_CUBE_MAP,dt.__webglTexture),te(n.TEXTURE_CUBE_MAP,y);for(let it=0;it<6;it++)if(y.mipmaps.length>0)for(let st=0;st<y.mipmaps.length;st++)yt(Y.__webglFramebuffer[it][st],L,y,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+it,st);else yt(Y.__webglFramebuffer[it],L,y,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+it,0);w(y)?M(n.TEXTURE_CUBE_MAP):y.mipmaps.length>0&&n.texParameteri(n.TEXTURE_CUBE_MAP,n.TEXTURE_MAX_LEVEL,y.mipmaps.length-1),e.unbindTexture()}else if(ct){for(let it=0,st=rt.length;it<st;it++){let vt=rt[it],F=i.get(vt),ot=n.TEXTURE_2D;(L.isWebGL3DRenderTarget||L.isWebGLArrayRenderTarget)&&(ot=L.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(ot,F.__webglTexture),te(ot,vt),yt(Y.__webglFramebuffer,L,vt,n.COLOR_ATTACHMENT0+it,ot,0),w(vt)&&M(ot)}e.unbindTexture()}else{let it=n.TEXTURE_2D;if((L.isWebGL3DRenderTarget||L.isWebGLArrayRenderTarget)&&(it=L.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(it,dt.__webglTexture),te(it,y),y.mipmaps.length>0)for(let st=0;st<y.mipmaps.length;st++)yt(Y.__webglFramebuffer[st],L,y,n.COLOR_ATTACHMENT0,it,st);else yt(Y.__webglFramebuffer,L,y,n.COLOR_ATTACHMENT0,it,0);w(y)?M(it):y.mipmaps.length>0&&n.texParameteri(it,n.TEXTURE_MAX_LEVEL,y.mipmaps.length-1),e.unbindTexture()}L.depthBuffer&&fe(L)}function z(L){let y=L.textures;for(let Y=0,dt=y.length;Y<dt;Y++){let rt=y[Y];if(w(rt)&&rt.mipmapsAutoUpdate===!0){let St=C(L),ct=i.get(rt).__webglTexture;e.bindTexture(St,ct),M(St),e.unbindTexture()}}}let se=[];function de(L){if(L.samples>0){if(At(L)===!1){let y=L.textures,Y=L.width,dt=L.height,rt=n.COLOR_BUFFER_BIT,St=L.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ct=i.get(L),it=y.length>1;if(it)for(let vt=0;vt<y.length;vt++)e.bindFramebuffer(n.FRAMEBUFFER,ct.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+vt,n.RENDERBUFFER,null),e.bindFramebuffer(n.FRAMEBUFFER,ct.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+vt,n.TEXTURE_2D,null,0);e.bindFramebuffer(n.READ_FRAMEBUFFER,ct.__webglMultisampledFramebuffer),L.texture.mipmaps.length>0?e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ct.__webglFramebuffer[0]):e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ct.__webglFramebuffer);for(let vt=0;vt<y.length;vt++){if(L.resolveDepthBuffer&&(L.depthBuffer&&(rt|=n.DEPTH_BUFFER_BIT),L.stencilBuffer&&L.resolveStencilBuffer&&(rt|=n.STENCIL_BUFFER_BIT)),it){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,ct.__webglColorRenderbuffer[vt]);let F=i.get(y[vt]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,F,0)}n.blitFramebuffer(0,0,Y,dt,0,0,Y,dt,rt,n.NEAREST),l===!0&&(se.length=0,se.push(n.COLOR_ATTACHMENT0+vt),L.depthBuffer&&L.storeMultisampledDepthBuffer===!1&&se.push(St),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,se))}if(e.bindFramebuffer(n.READ_FRAMEBUFFER,null),e.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),it)for(let vt=0;vt<y.length;vt++){e.bindFramebuffer(n.FRAMEBUFFER,ct.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+vt,n.RENDERBUFFER,ct.__webglColorRenderbuffer[vt]);let F=i.get(y[vt]).__webglTexture;e.bindFramebuffer(n.FRAMEBUFFER,ct.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+vt,n.TEXTURE_2D,F,0)}e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ct.__webglMultisampledFramebuffer)}else if(L.depthBuffer&&L.storeMultisampledDepthBuffer===!1&&l){let y=L.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[y])}}}function we(L){return Math.min(s.maxSamples,L.samples)}function At(L){let y=i.get(L);return L.samples>0&&t.has("WEBGL_multisampled_render_to_texture")===!0&&y.__useRenderToTexture!==!1}function Ne(L){let y=o.render.frame;h.get(L)!==y&&(h.set(L,y),L.update())}function Wt(L,y){let Y=L.colorSpace,dt=L.format,rt=L.type;return L.isCompressedTexture===!0||L.isVideoTexture===!0||Y!==zr&&Y!==Li&&(be.getTransfer(Y)===Le?(dt!==Kn||rt!==wn)&&jt("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):ne("WebGLTextures: Unsupported texture color space:",Y)),y}function Jt(L){return typeof HTMLImageElement<"u"&&L instanceof HTMLImageElement?(c.width=L.naturalWidth||L.width,c.height=L.naturalHeight||L.height):typeof VideoFrame<"u"&&L instanceof VideoFrame?(c.width=L.displayWidth,c.height=L.displayHeight):(c.width=L.width,c.height=L.height),c}this.allocateTextureUnit=Nt,this.resetTextureUnits=K,this.getTextureUnits=at,this.setTextureUnits=_t,this.setTexture2D=wt,this.setTexture2DArray=It,this.setTexture3D=Vt,this.setTextureCube=Et,this.rebindTextures=Zt,this.setupRenderTarget=ye,this.updateRenderTargetMipmap=z,this.updateMultisampleRenderTarget=de,this.setupDepthRenderbuffer=fe,this.setupFrameBufferTexture=yt,this.useMultisampledRTT=At,this.dispose=D}function Oy(n,t){function e(i,s=Li){let r,o=be.getTransfer(s);if(i===wn)return n.UNSIGNED_BYTE;if(i===ul)return n.UNSIGNED_SHORT_4_4_4_4;if(i===fl)return n.UNSIGNED_SHORT_5_5_5_1;if(i===Dh)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===Nh)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===Ih)return n.BYTE;if(i===Lh)return n.SHORT;if(i===dr)return n.UNSIGNED_SHORT;if(i===hl)return n.INT;if(i===Zn)return n.UNSIGNED_INT;if(i===zn)return n.FLOAT;if(i===Jn)return n.HALF_FLOAT;if(i===Uh)return n.ALPHA;if(i===Fh)return n.RGB;if(i===Kn)return n.RGBA;if(i===Ei)return n.DEPTH_COMPONENT;if(i===Ii)return n.DEPTH_STENCIL;if(i===dl)return n.RED;if(i===pl)return n.RED_INTEGER;if(i===ns)return n.RG;if(i===ml)return n.RG_INTEGER;if(i===gl)return n.RGBA_INTEGER;if(i===wo||i===To||i===Eo||i===Ao)if(o===Le)if(r=t.get("WEBGL_compressed_texture_s3tc_srgb"),r!==null){if(i===wo)return r.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===To)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Eo)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Ao)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(r=t.get("WEBGL_compressed_texture_s3tc"),r!==null){if(i===wo)return r.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===To)return r.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Eo)return r.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Ao)return r.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===_l||i===xl||i===yl||i===vl)if(r=t.get("WEBGL_compressed_texture_pvrtc"),r!==null){if(i===_l)return r.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===xl)return r.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===yl)return r.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===vl)return r.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===Ml||i===Sl||i===bl||i===wl||i===Tl||i===Ro||i===El)if(r=t.get("WEBGL_compressed_texture_etc"),r!==null){if(i===Ml||i===Sl)return o===Le?r.COMPRESSED_SRGB8_ETC2:r.COMPRESSED_RGB8_ETC2;if(i===bl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:r.COMPRESSED_RGBA8_ETC2_EAC;if(i===wl)return r.COMPRESSED_R11_EAC;if(i===Tl)return r.COMPRESSED_SIGNED_R11_EAC;if(i===Ro)return r.COMPRESSED_RG11_EAC;if(i===El)return r.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===Al||i===Rl||i===Cl||i===Pl||i===Il||i===Ll||i===Dl||i===Nl||i===Ul||i===Fl||i===Ol||i===Bl||i===kl||i===zl)if(r=t.get("WEBGL_compressed_texture_astc"),r!==null){if(i===Al)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:r.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===Rl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:r.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Cl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:r.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===Pl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:r.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Il)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:r.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===Ll)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:r.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===Dl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:r.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===Nl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:r.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===Ul)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:r.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===Fl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:r.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===Ol)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:r.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===Bl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:r.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===kl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:r.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===zl)return o===Le?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:r.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===Hl||i===Gl||i===Vl)if(r=t.get("EXT_texture_compression_bptc"),r!==null){if(i===Hl)return o===Le?r.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:r.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===Gl)return r.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===Vl)return r.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===Wl||i===Xl||i===Co||i===ql)if(r=t.get("EXT_texture_compression_rgtc"),r!==null){if(i===Wl)return r.COMPRESSED_RED_RGTC1_EXT;if(i===Xl)return r.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===Co)return r.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===ql)return r.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===Es?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:e}}var By=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,ky=`
uniform sampler2DArray depthColor;
uniform float depthWidth;
uniform float depthHeight;

void main() {

	vec2 coord = vec2( gl_FragCoord.x / depthWidth, gl_FragCoord.y / depthHeight );

	if ( coord.x >= 1.0 ) {

		gl_FragDepth = texture( depthColor, vec3( coord.x - 1.0, coord.y, 1 ) ).r;

	} else {

		gl_FragDepth = texture( depthColor, vec3( coord.x, coord.y, 0 ) ).r;

	}

}`,au=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(t,e){if(this.texture===null){let i=new Kr(t.texture);(t.depthNear!==e.depthNear||t.depthFar!==e.depthFar)&&(this.depthNear=t.depthNear,this.depthFar=t.depthFar),this.texture=i}}getMesh(t){if(this.texture!==null&&this.mesh===null){let e=t.cameras[0].viewport,i=new hi({vertexShader:By,fragmentShader:ky,uniforms:{depthColor:{value:this.texture},depthWidth:{value:e.z},depthHeight:{value:e.w}}});this.mesh=new Ae(new Ki(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},lu=class extends li{constructor(t,e){super();let i=this,s=null,r=1,o=null,a="local-floor",l=1,c=null,h=null,f=null,u=null,d=null,_=null,S=typeof XRWebGLBinding<"u",m=new au,g={},x=e.getContextAttributes(),w=null,M=null,C=[],T=[],p=new xt,v=null,A=null,E=new mn;E.viewport=new He;let R=new mn;R.viewport=new He;let O=[E,R],H=new sl,N=null,D=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(j){let wt=C[j];return wt===void 0&&(wt=new rr,C[j]=wt),wt.getTargetRaySpace()},this.getControllerGrip=function(j){let wt=C[j];return wt===void 0&&(wt=new rr,C[j]=wt),wt.getGripSpace()},this.getHand=function(j){let wt=C[j];return wt===void 0&&(wt=new rr,C[j]=wt),wt.getHandSpace()};function U(j){let wt=T.indexOf(j.inputSource);if(wt===-1)return;let It=C[wt];It!==void 0&&(It.update(j.inputSource,j.frame,c||o),It.dispatchEvent({type:j.type,data:j.inputSource}))}function I(){s.removeEventListener("select",U),s.removeEventListener("selectstart",U),s.removeEventListener("selectend",U),s.removeEventListener("squeeze",U),s.removeEventListener("squeezestart",U),s.removeEventListener("squeezeend",U),s.removeEventListener("end",I),s.removeEventListener("inputsourceschange",k);for(let j=0;j<C.length;j++){let wt=T[j];wt!==null&&(T[j]=null,C[j].disconnect(wt))}N=null,D=null,m.reset();for(let j in g)delete g[j];if(t.setRenderTarget(w),d=null,u=null,f=null,s=null,M=null,Nt.stop(),i.isPresenting=!1,t.setPixelRatio(v),t.setSize(p.width,p.height,!1),A!==null){let j=A.camera;j.fov=A.fov,j.zoom=A.zoom,j.updateProjectionMatrix(),A=null}i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(j){r=j,i.isPresenting===!0&&jt("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(j){a=j,i.isPresenting===!0&&jt("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return c||o},this.setReferenceSpace=function(j){c=j},this.getBaseLayer=function(){return u!==null?u:d},this.getBinding=function(){return f===null&&S&&(f=new XRWebGLBinding(s,e)),f},this.getFrame=function(){return _},this.getSession=function(){return s},this.setSession=async function(j){if(s=j,s!==null){if(w=t.getRenderTarget(),s.addEventListener("select",U),s.addEventListener("selectstart",U),s.addEventListener("selectend",U),s.addEventListener("squeeze",U),s.addEventListener("squeezestart",U),s.addEventListener("squeezeend",U),s.addEventListener("end",I),s.addEventListener("inputsourceschange",k),x.xrCompatible!==!0&&await e.makeXRCompatible(),v=t.getPixelRatio(),t.getSize(p),S&&"createProjectionLayer"in XRWebGLBinding.prototype){let It=null,Vt=null,Et=null;x.depth&&(Et=x.stencil?e.DEPTH24_STENCIL8:e.DEPTH_COMPONENT24,It=x.stencil?Ii:Ei,Vt=x.stencil?Es:Zn);let Ot={colorFormat:e.RGBA8,depthFormat:Et,scaleFactor:r};f=this.getBinding(),u=f.createProjectionLayer(Ot),s.updateRenderState({layers:[u]}),t.setPixelRatio(1),t.setSize(u.textureWidth,u.textureHeight,!1),M=new Rn(u.textureWidth,u.textureHeight,{format:Kn,type:wn,depthTexture:new Ri(u.textureWidth,u.textureHeight,Vt,void 0,void 0,void 0,void 0,void 0,void 0,It),stencilBuffer:x.stencil,colorSpace:t.outputColorSpace,samples:x.antialias?4:0,resolveDepthBuffer:u.ignoreDepthValues===!1,resolveStencilBuffer:u.ignoreDepthValues===!1,storeMultisampledDepthBuffer:u.ignoreDepthValues===!1,storeMultisampledStencilBuffer:u.ignoreDepthValues===!1})}else{let It={antialias:x.antialias,alpha:!0,depth:x.depth,stencil:x.stencil,framebufferScaleFactor:r};d=new XRWebGLLayer(s,e,It),s.updateRenderState({baseLayer:d}),t.setPixelRatio(1),t.setSize(d.framebufferWidth,d.framebufferHeight,!1),M=new Rn(d.framebufferWidth,d.framebufferHeight,{format:Kn,type:wn,colorSpace:t.outputColorSpace,stencilBuffer:x.stencil,resolveDepthBuffer:d.ignoreDepthValues===!1,resolveStencilBuffer:d.ignoreDepthValues===!1,storeMultisampledDepthBuffer:d.ignoreDepthValues===!1,storeMultisampledStencilBuffer:d.ignoreDepthValues===!1})}M.isXRRenderTarget=!0,this.setFoveation(l),c=null,o=await s.requestReferenceSpace(a),Nt.setContext(s),Nt.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(s!==null)return s.environmentBlendMode},this.getDepthTexture=function(){return m.getDepthTexture()};function k(j){for(let wt=0;wt<j.removed.length;wt++){let It=j.removed[wt],Vt=T.indexOf(It);Vt>=0&&(T[Vt]=null,C[Vt].disconnect(It))}for(let wt=0;wt<j.added.length;wt++){let It=j.added[wt],Vt=T.indexOf(It);if(Vt===-1){for(let Ot=0;Ot<C.length;Ot++)if(Ot>=T.length){T.push(It),Vt=Ot;break}else if(T[Ot]===null){T[Ot]=It,Vt=Ot;break}if(Vt===-1)break}let Et=C[Vt];Et&&Et.connect(It)}}function V(j,wt){wt===null?j.matrixWorld.copy(j.matrix):j.matrixWorld.multiplyMatrices(wt.matrixWorld,j.matrix),j.matrixWorldInverse.copy(j.matrixWorld).invert()}this.updateCamera=function(j){if(s===null)return;let wt=j.near,It=j.far;m.texture!==null&&(m.depthNear>0&&(wt=m.depthNear),m.depthFar>0&&(It=m.depthFar)),H.near=R.near=E.near=wt,H.far=R.far=E.far=It,(N!==H.near||D!==H.far)&&(s.updateRenderState({depthNear:H.near,depthFar:H.far}),N=H.near,D=H.far),H.layers.mask=j.layers.mask|6,E.layers.mask=H.layers.mask&-5,R.layers.mask=H.layers.mask&-3;let Vt=j.parent,Et=H.cameras;V(H,Vt);for(let Ot=0;Ot<Et.length;Ot++)V(Et[Ot],Vt);H.projectionMatrix.copy(E.projectionMatrix),H.projectionMatrixInverse.copy(E.projectionMatrixInverse),A===null&&j.isPerspectiveCamera&&(A={camera:j,fov:j.fov,zoom:j.zoom}),K(j,H,Vt)};function K(j,wt,It){It===null?j.matrix.copy(wt.matrixWorld):(j.matrix.copy(It.matrixWorld),j.matrix.invert(),j.matrix.multiply(wt.matrixWorld)),j.matrix.decompose(j.position,j.quaternion,j.scale),j.updateMatrixWorld(!0),j.projectionMatrix.copy(wt.projectionMatrix),j.projectionMatrixInverse.copy(wt.projectionMatrixInverse),j.isPerspectiveCamera&&(j.fov=Na*2*Math.atan(1/j.projectionMatrix.elements[5]),j.zoom=1)}this.getCamera=function(){return H},this.getFoveation=function(){if(!(u===null&&d===null))return l},this.setFoveation=function(j){l=j,u!==null&&(u.fixedFoveation=j),d!==null&&d.fixedFoveation!==void 0&&(d.fixedFoveation=j)},this.hasDepthSensing=function(){return m.texture!==null},this.getDepthSensingMesh=function(){return m.getMesh(H)},this.getCameraTexture=function(j){return g[j]};let at=null;function _t(j,wt){if(h=wt.getViewerPose(c||o),_=wt,h!==null){let It=h.views;d!==null&&(t.setRenderTargetFramebuffer(M,d.framebuffer),t.setRenderTarget(M));let Vt=!1;It.length!==H.cameras.length&&(H.cameras.length=0,Vt=!0);for(let $t=0;$t<It.length;$t++){let te=It[$t],ue=null;if(d!==null)ue=d.getViewport(te);else{let ht=f.getViewSubImage(u,te);ue=ht.viewport,$t===0&&(t.setRenderTargetTextures(M,ht.colorTexture,ht.depthStencilTexture),t.setRenderTarget(M))}let lt=O[$t];lt===void 0&&(lt=new mn,lt.layers.enable($t),lt.viewport=new He,O[$t]=lt),lt.matrix.fromArray(te.transform.matrix),lt.matrix.decompose(lt.position,lt.quaternion,lt.scale),lt.projectionMatrix.fromArray(te.projectionMatrix),lt.projectionMatrixInverse.copy(lt.projectionMatrix).invert(),lt.viewport.set(ue.x,ue.y,ue.width,ue.height),$t===0&&(H.matrix.copy(lt.matrix),H.matrix.decompose(H.position,H.quaternion,H.scale)),Vt===!0&&H.cameras.push(lt)}let Et=s.enabledFeatures;if(Et&&Et.includes("depth-sensing")&&s.depthUsage=="gpu-optimized"&&S){f=i.getBinding();let $t=f.getDepthInformation(It[0]);$t&&$t.isValid&&$t.texture&&m.init($t,s.renderState)}if(Et&&Et.includes("camera-access")&&S){t.state.unbindTexture(),f=i.getBinding();for(let $t=0;$t<It.length;$t++){let te=It[$t].camera;if(te){let ue=g[te];ue||(ue=new Kr,g[te]=ue);let lt=f.getCameraImage(te);ue.sourceTexture=lt}}}}for(let It=0;It<C.length;It++){let Vt=T[It],Et=C[It];Vt!==null&&Et!==void 0&&Et.update(Vt,wt,c||o)}at&&at(j,wt),wt.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:wt}),_=null}let Nt=new Fd;Nt.setAnimationLoop(_t),this.setAnimationLoop=function(j){at=j},this.dispose=function(){}}},zy=new De,qd=new oe;qd.set(-1,0,0,0,1,0,0,0,1);function Hy(n,t){function e(m,g){m.matrixAutoUpdate===!0&&m.updateMatrix(),g.value.copy(m.matrix)}function i(m,g){g.color.getRGB(m.fogColor.value,Wh(n)),g.isFog?(m.fogNear.value=g.near,m.fogFar.value=g.far):g.isFogExp2&&(m.fogDensity.value=g.density)}function s(m,g,x,w,M){g.isNodeMaterial?g.uniformsNeedUpdate=!1:g.isMeshBasicMaterial?r(m,g):g.isMeshLambertMaterial?(r(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshToonMaterial?(r(m,g),f(m,g)):g.isMeshPhongMaterial?(r(m,g),h(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshStandardMaterial?(r(m,g),u(m,g),g.isMeshPhysicalMaterial&&d(m,g,M)):g.isMeshMatcapMaterial?(r(m,g),_(m,g)):g.isMeshDepthMaterial?r(m,g):g.isMeshDistanceMaterial?(r(m,g),S(m,g)):g.isMeshNormalMaterial?r(m,g):g.isLineBasicMaterial?(o(m,g),g.isLineDashedMaterial&&a(m,g)):g.isPointsMaterial?l(m,g,x,w):g.isSpriteMaterial?c(m,g):g.isShadowMaterial?(m.color.value.copy(g.color),m.opacity.value=g.opacity):g.isShaderMaterial&&(g.uniformsNeedUpdate=!1)}function r(m,g){m.opacity.value=g.opacity,g.color&&m.diffuse.value.copy(g.color),g.emissive&&m.emissive.value.copy(g.emissive).multiplyScalar(g.emissiveIntensity),g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.bumpMap&&(m.bumpMap.value=g.bumpMap,e(g.bumpMap,m.bumpMapTransform),m.bumpScale.value=g.bumpScale,g.side===ln&&(m.bumpScale.value*=-1)),g.normalMap&&(m.normalMap.value=g.normalMap,e(g.normalMap,m.normalMapTransform),m.normalScale.value.copy(g.normalScale),g.side===ln&&m.normalScale.value.negate()),g.displacementMap&&(m.displacementMap.value=g.displacementMap,e(g.displacementMap,m.displacementMapTransform),m.displacementScale.value=g.displacementScale,m.displacementBias.value=g.displacementBias),g.emissiveMap&&(m.emissiveMap.value=g.emissiveMap,e(g.emissiveMap,m.emissiveMapTransform)),g.specularMap&&(m.specularMap.value=g.specularMap,e(g.specularMap,m.specularMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest);let x=t.get(g),w=x.envMap,M=x.envMapRotation;w&&(m.envMap.value=w,m.envMapRotation.value.setFromMatrix4(zy.makeRotationFromEuler(M)).transpose(),w.isCubeTexture&&w.isRenderTargetTexture===!1&&m.envMapRotation.value.premultiply(qd),m.reflectivity.value=g.reflectivity,m.ior.value=g.ior,m.refractionRatio.value=g.refractionRatio),g.lightMap&&(m.lightMap.value=g.lightMap,m.lightMapIntensity.value=g.lightMapIntensity,e(g.lightMap,m.lightMapTransform)),g.aoMap&&(m.aoMap.value=g.aoMap,m.aoMapIntensity.value=g.aoMapIntensity,e(g.aoMap,m.aoMapTransform))}function o(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform))}function a(m,g){m.dashSize.value=g.dashSize,m.totalSize.value=g.dashSize+g.gapSize,m.scale.value=g.scale}function l(m,g,x,w){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.size.value=g.size*x,m.scale.value=w*.5,g.map&&(m.map.value=g.map,e(g.map,m.uvTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function c(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.rotation.value=g.rotation,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function h(m,g){m.specular.value.copy(g.specular),m.shininess.value=Math.max(g.shininess,1e-4)}function f(m,g){g.gradientMap&&(m.gradientMap.value=g.gradientMap)}function u(m,g){m.metalness.value=g.metalness,g.metalnessMap&&(m.metalnessMap.value=g.metalnessMap,e(g.metalnessMap,m.metalnessMapTransform)),m.roughness.value=g.roughness,g.roughnessMap&&(m.roughnessMap.value=g.roughnessMap,e(g.roughnessMap,m.roughnessMapTransform)),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)}function d(m,g,x){m.ior.value=g.ior,g.diffuseRoughness>0&&(m.diffuseRoughness.value=g.diffuseRoughness,g.diffuseRoughnessMap&&(m.diffuseRoughnessMap.value=g.diffuseRoughnessMap,e(g.diffuseRoughnessMap,m.diffuseRoughnessMapTransform))),g.sheen>0&&(m.sheenColor.value.copy(g.sheenColor).multiplyScalar(g.sheen),m.sheenRoughness.value=g.sheenRoughness,g.sheenColorMap&&(m.sheenColorMap.value=g.sheenColorMap,e(g.sheenColorMap,m.sheenColorMapTransform)),g.sheenRoughnessMap&&(m.sheenRoughnessMap.value=g.sheenRoughnessMap,e(g.sheenRoughnessMap,m.sheenRoughnessMapTransform))),g.clearcoat>0&&(m.clearcoat.value=g.clearcoat,m.clearcoatRoughness.value=g.clearcoatRoughness,g.clearcoatMap&&(m.clearcoatMap.value=g.clearcoatMap,e(g.clearcoatMap,m.clearcoatMapTransform)),g.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=g.clearcoatRoughnessMap,e(g.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),g.clearcoatNormalMap&&(m.clearcoatNormalMap.value=g.clearcoatNormalMap,e(g.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(g.clearcoatNormalScale),g.side===ln&&m.clearcoatNormalScale.value.negate())),g.dispersion>0&&(m.dispersion.value=g.dispersion),g.retroreflectivity>0&&(m.retroreflectivity.value=g.retroreflectivity),g.iridescence>0&&(m.iridescence.value=g.iridescence,m.iridescenceIOR.value=g.iridescenceIOR,m.iridescenceThicknessMinimum.value=g.iridescenceThicknessMinimum,m.iridescenceThicknessMaximum.value=g.iridescenceThicknessMaximum,g.iridescenceMap&&(m.iridescenceMap.value=g.iridescenceMap,e(g.iridescenceMap,m.iridescenceMapTransform)),g.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=g.iridescenceThicknessMap,e(g.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),g.transmission>0&&(m.transmission.value=g.transmission,m.transmissionSamplerMap.value=x.texture,m.transmissionSamplerSize.value.set(x.width,x.height),g.transmissionMap&&(m.transmissionMap.value=g.transmissionMap,e(g.transmissionMap,m.transmissionMapTransform)),m.thickness.value=g.thickness,g.thicknessMap&&(m.thicknessMap.value=g.thicknessMap,e(g.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=g.attenuationDistance,m.attenuationColor.value.copy(g.attenuationColor)),g.anisotropy>0&&(m.anisotropyVector.value.set(g.anisotropy*Math.cos(g.anisotropyRotation),g.anisotropy*Math.sin(g.anisotropyRotation)),g.anisotropyMap&&(m.anisotropyMap.value=g.anisotropyMap,e(g.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=g.specularIntensity,m.specularColor.value.copy(g.specularColor),g.specularColorMap&&(m.specularColorMap.value=g.specularColorMap,e(g.specularColorMap,m.specularColorMapTransform)),g.specularIntensityMap&&(m.specularIntensityMap.value=g.specularIntensityMap,e(g.specularIntensityMap,m.specularIntensityMapTransform))}function _(m,g){g.matcap&&(m.matcap.value=g.matcap)}function S(m,g){let x=t.get(g).light;m.referencePosition.value.setFromMatrixPosition(x.matrixWorld),m.nearDistance.value=x.shadow.camera.near,m.farDistance.value=x.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:s}}function Gy(n,t,e,i){let s={},r={};function o(x,w){let M=w.program;i.uniformBlockBinding(x,M,s[x.id])}function a(x,w){let M=s[x.id];M===void 0&&(_(x),M=l(x),s[x.id]=M,x.addEventListener("dispose",m));let C=w.program;i.updateUBOMapping(x,C);let T=t.render.frame;r[x.id]!==T&&(c(x),r[x.id]=T)}function l(x){let w=n.createBuffer(),M=x.__size,C=x.usage;return n.bindBuffer(n.UNIFORM_BUFFER,w),n.bufferData(n.UNIFORM_BUFFER,M,C),n.bindBuffer(n.UNIFORM_BUFFER,null),w}function c(x){let w=s[x.id],M=x.uniforms,C=x.__cache;n.bindBuffer(n.UNIFORM_BUFFER,w);for(let T=0,p=M.length;T<p;T++){let v=M[T];if(Array.isArray(v))for(let A=0,E=v.length;A<E;A++)h(v[A],T,A,C);else h(v,T,0,C)}n.bindBuffer(n.UNIFORM_BUFFER,null)}function h(x,w,M,C){if(u(x,w,M,C)===!0){let T=x.__offset,p=x.value;if(Array.isArray(p)){let v=0;for(let A=0;A<p.length;A++){let E=p[A],R=S(E,!0);f(E,x.__data,v),v+=R.storage/Float32Array.BYTES_PER_ELEMENT}}else f(p,x.__data,0);n.bufferSubData(n.UNIFORM_BUFFER,T,x.__data)}}function f(x,w,M){typeof x=="number"||typeof x=="boolean"?w[M]=x:x.isMatrix3?(w[M]=x.elements[0],w[M+1]=x.elements[1],w[M+2]=x.elements[2],w[M+3]=0,w[M+4]=x.elements[3],w[M+5]=x.elements[4],w[M+6]=x.elements[5],w[M+7]=0,w[M+8]=x.elements[6],w[M+9]=x.elements[7],w[M+10]=x.elements[8],w[M+11]=0):ArrayBuffer.isView(x)?w.set(x.subarray(0,w.length-M),M):x.toArray(w,M)}function u(x,w,M,C){let T=x.value,p=w+"_"+M;if(Array.isArray(T)){C[p]===void 0&&(C[p]=[]);let v=C[p],A=!1;for(let E=0;E<T.length;E++)d(T[E],v,E)===!0&&(A=!0);return A}return d(T,C,p)}function d(x,w,M){if(w[M]===void 0)return typeof x=="number"||typeof x=="boolean"?w[M]=x:ArrayBuffer.isView(x)?w[M]=x.slice():w[M]=x.clone(),!0;{let C=w[M];if(typeof x=="number"||typeof x=="boolean"){if(C!==x)return w[M]=x,!0}else{if(ArrayBuffer.isView(x))return!0;if(C.equals(x)===!1)return C.copy(x),!0}}return!1}function _(x){let w=x.uniforms,M=0,C=16;for(let p=0,v=w.length;p<v;p++){let A=Array.isArray(w[p])?w[p]:[w[p]];for(let E=0,R=A.length;E<R;E++){let O=A[E],H=Array.isArray(O.value)?O.value:[O.value],N=Array.isArray(w[p])||Array.isArray(O.value),D=M;for(let I=0,k=H.length;I<k;I++){let V=H[I],K=S(V,N),at=M%C,_t=at%K.boundary,Nt=at+_t;M+=_t,Nt!==0&&C-Nt<K.storage&&(M+=C-Nt),I===0&&(D=M),M+=K.storage}let U=O.type==="int"?Int32Array:O.type==="uint"?Uint32Array:Float32Array;O.__data=new U((M-D)/Float32Array.BYTES_PER_ELEMENT),O.__offset=D}}let T=M%C;return T>0&&(M+=C-T),x.__size=M,x.__cache={},this}function S(x,w){let M={boundary:0,storage:0};return typeof x=="number"||typeof x=="boolean"?(M.boundary=4,M.storage=4):x.isVector2?(M.boundary=8,M.storage=8):x.isVector3||x.isColor?(M.boundary=16,M.storage=12):x.isVector4?(M.boundary=16,M.storage=16):x.isMatrix3?(M.boundary=16,M.storage=48):x.isMatrix4?(M.boundary=16,M.storage=64):x.isTexture?jt("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(x)?(M.boundary=16,M.storage=x.byteLength):jt("WebGLRenderer: Unsupported uniform value type.",x),w===!0&&(M.boundary=16,M.storage=Math.ceil(M.storage/16)*16),M}function m(x){let w=x.target;w.removeEventListener("dispose",m),n.deleteBuffer(s[w.id]),delete s[w.id],delete r[w.id]}function g(){for(let x in s)n.deleteBuffer(s[x]);s={},r={}}return{bind:o,update:a,dispose:g}}var Vy=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),di=null;function Wy(){return di===null&&(di=new Yr(Vy,16,16,ns,Jn),di.name="DFG_LUT",di.minFilter=yn,di.magFilter=yn,di.wrapS=oi,di.wrapT=oi,di.generateMipmaps=!1,di.needsUpdate=!0),di}var Zl=class{constructor(t={}){let{canvas:e=nd(),context:i=null,depth:s=!0,stencil:r=!1,alpha:o=!1,antialias:a=!1,premultipliedAlpha:l=!0,preserveDrawingBuffer:c=!1,powerPreference:h="default",failIfMajorPerformanceCaveat:f=!1,reversedDepthBuffer:u=!1,outputBufferType:d=wn}=t;this.isWebGLRenderer=!0;let _;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");_=i.getContextAttributes().alpha}else _=o;let S=d,m=new Set([gl,ml,pl]),g=new Set([wn,Zn,dr,Es,ul,fl]),x=new Uint32Array(4),w=new Int32Array(4),M={textures:[],min:[],max:[],resolution:[]},C=null,T=null,p=[],v=[],A=null;this.domElement=e,this.debug={checkShaderErrors:!0,diagnostics:{keywords:!1},onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=fi,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let E=this,R=!1,O=null,H=null,N=null,D=null;this._outputColorSpace=xn;let U=0,I=0,k=null,V=-1,K=null,at=new He,_t=new He,Nt=null,j=new ce(0),wt=0,It=e.width,Vt=e.height,Et=1,Ot=null,xe=null,$t=new He(0,0,It,Vt),te=new He(0,0,It,Vt),ue=!1,lt=new $i,ht=new Ba,ft=!1,Pt=!1,yt=new De,ee=new W,Bt=new He,fe={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},Zt=!1;function ye(){return k===null?Et:1}let z=i;function se(b,B){return e.getContext(b,B)}let de,we,At,Ne,Wt,Jt,L,y,Y,dt,rt,St,ct,it,st,vt,F,ot,et,bt,gt,Mt,Gt;try{let b={alpha:!0,depth:s,stencil:r,antialias:a,premultipliedAlpha:l,preserveDrawingBuffer:c,powerPreference:h,failIfMajorPerformanceCaveat:f};if("setAttribute"in e&&e.setAttribute("data-engine",`three.js r${"187"}`),e.addEventListener("webglcontextlost",Xt,!1),e.addEventListener("webglcontextrestored",Kt,!1),e.addEventListener("webglcontextcreationerror",P,!1),z===null){let B="webgl2";if(z=se(B,b),z===null)throw se(B)?new Error("THREE.WebGLRenderer: Error creating WebGL context with your selected attributes."):new Error("THREE.WebGLRenderer: Error creating WebGL context.")}ie()}catch(b){throw e.removeEventListener("webglcontextlost",Xt,!1),e.removeEventListener("webglcontextrestored",Kt,!1),e.removeEventListener("webglcontextcreationerror",P,!1),ne("WebGLRenderer: "+b.message),b}function ie(){de=new ex(z),de.init(),gt=new Oy(z,de),we=new W_(z,de,t,gt),At=new Uy(z,de),we.reversedDepthBuffer&&u&&At.buffers.depth.setReversed(!0),H=z.createFramebuffer(),N=z.createFramebuffer(),D=z.createFramebuffer(),Ne=new sx(z),Wt=new My,Jt=new Fy(z,de,At,Wt,we,gt,Ne),L=new tx(E),y=new og(z),Mt=new G_(z,y),Y=new nx(z,y,Ne,Mt),dt=new ox(z,Y,y,Mt,Ne),ot=new rx(z,we,Jt),st=new X_(Wt),rt=new vy(E,L,de,we,Mt,st),St=new Hy(E,Wt),ct=new by,it=new Cy(de),F=new H_(E,L,At,dt,_,l),vt=new Ny(E,dt,we),Gt=new Gy(z,Ne,we,At),et=new V_(z,de,Ne),bt=new ix(z,de,Ne),Ne.programs=rt.programs,E.capabilities=we,E.extensions=de,E.properties=Wt,E.renderLists=ct,E.shadowMap=vt,E.state=At,E.info=Ne}S!==wn&&(A=new lx(S,e.width,e.height,a,s,r));let pt=new lu(E,z);this.xr=pt,this.getContext=function(){return z},this.getContextAttributes=function(){return z.getContextAttributes()},this.forceContextLoss=function(){let b=de.get("WEBGL_lose_context");b&&b.loseContext()},this.forceContextRestore=function(){let b=de.get("WEBGL_lose_context");b&&b.restoreContext()},this.getPixelRatio=function(){return Et},this.setPixelRatio=function(b){b!==void 0&&(Et=b,this.setSize(It,Vt,!1))},this.getSize=function(b){return b.set(It,Vt)},this.setSize=function(b,B,Z=!0){if(pt.isPresenting){jt("WebGLRenderer: Can't change size while VR device is presenting.");return}It=b,Vt=B,e.width=Math.floor(b*Et),e.height=Math.floor(B*Et),Z===!0&&(e.style.width=b+"px",e.style.height=B+"px"),A!==null&&A.setSize(e.width,e.height),this.setViewport(0,0,b,B)},this.getDrawingBufferSize=function(b){return b.set(It*Et,Vt*Et).floor()},this.setDrawingBufferSize=function(b,B,Z){It=b,Vt=B,Et=Z,e.width=Math.floor(b*Z),e.height=Math.floor(B*Z),this.setViewport(0,0,b,B)},this.setEffects=function(b){if(S===wn){ne("WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(b){for(let B=0;B<b.length;B++)if(b[B].isOutputPass===!0){jt("WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}A.setEffects(b||[])},this.getCurrentViewport=function(b){return b.copy(at)},this.getViewport=function(b){return b.copy($t)},this.setViewport=function(b,B,Z,q){b.isVector4?$t.set(b.x,b.y,b.z,b.w):$t.set(b,B,Z,q),At.viewport(at.copy($t).multiplyScalar(ye()).round())},this.getScissor=function(b){return b.copy(te)},this.setScissor=function(b,B,Z,q){b.isVector4?te.set(b.x,b.y,b.z,b.w):te.set(b,B,Z,q),At.scissor(_t.copy(te).multiplyScalar(ye()).round())},this.getScissorTest=function(){return ue},this.setScissorTest=function(b){At.setScissorTest(ue=b)},this.setOpaqueSort=function(b){Ot=b},this.setTransparentSort=function(b){xe=b},this.getClearColor=function(b){return b.copy(F.getClearColor())},this.setClearColor=function(){F.setClearColor(...arguments)},this.getClearAlpha=function(){return F.getClearAlpha()},this.setClearAlpha=function(){F.setClearAlpha(...arguments)},this.clear=function(b=!0,B=!0,Z=!0){let q=0;if(b){let $=!1;if(k!==null){let Tt=k.texture.format;$=m.has(Tt)}if($){let Tt=k.texture.type,Ft=g.has(Tt),Rt=F.getClearColor(),Ut=F.getClearAlpha(),qt=Rt.r,le=Rt.g,Me=Rt.b;Ft?(x[0]=qt,x[1]=le,x[2]=Me,x[3]=Ut,z.clearBufferuiv(z.COLOR,0,x)):(w[0]=qt,w[1]=le,w[2]=Me,w[3]=Ut,z.clearBufferiv(z.COLOR,0,w))}else q|=z.COLOR_BUFFER_BIT}B&&(q|=z.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),Z&&(q|=z.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),q!==0&&z.clear(q)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(b){b.setRenderer(this),O=b},this.dispose=function(){e.removeEventListener("webglcontextlost",Xt,!1),e.removeEventListener("webglcontextrestored",Kt,!1),e.removeEventListener("webglcontextcreationerror",P,!1),F.dispose(),ct.dispose(),it.dispose(),Jt.dispose(),Wt.dispose(),L.dispose(),dt.dispose(),Y.dispose(),Mt.dispose(),Gt.dispose(),rt.dispose(),pt.dispose(),pt.removeEventListener("sessionstart",Xe),pt.removeEventListener("sessionend",rn),Fn.stop()};function Xt(b){b.preventDefault(),Hh("WebGLRenderer: Context Lost."),R=!0}function Kt(){Hh("WebGLRenderer: Context Restored."),R=!1;let b=Ne.autoReset,B=vt.enabled,Z=vt.autoUpdate,q=vt.needsUpdate,$=vt.type;ie(),Ne.autoReset=b,vt.enabled=B,vt.autoUpdate=Z,vt.needsUpdate=q,vt.type=$}function P(b){ne("WebGLRenderer: A WebGL context could not be created. Reason: ",b.statusMessage)}function X(b){let B=b.target;B.removeEventListener("dispose",X),J(B)}function J(b){mt(b),Wt.remove(b)}function mt(b){let B=Wt.get(b).programs;B!==void 0&&(B.forEach(function(Z){rt.releaseProgram(Z)}),b.isShaderMaterial&&rt.releaseShaderCache(b))}this.renderBufferDirect=function(b,B,Z,q,$,Tt){B===null&&(B=fe);let Ft=$.isMesh&&$.matrixWorld.determinantAffine()<0,Rt=kt(b,B,Z,q,$);At.setMaterial(q,Ft);let Ut=Z.index,qt=1;if(q.wireframe===!0){if(Ut=Y.getWireframeAttribute(Z),Ut===void 0)return;qt=2}let le=Z.drawRange,Me=Z.attributes.position,zt=le.start*qt,Se=(le.start+le.count)*qt;Tt!==null&&(zt=Math.max(zt,Tt.start*qt),Se=Math.min(Se,(Tt.start+Tt.count)*qt)),Ut!==null?(zt=Math.max(zt,0),Se=Math.min(Se,Ut.count)):Me!=null&&(zt=Math.max(zt,0),Se=Math.min(Se,Me.count));let qe=Se-zt;if(qe<0||qe===1/0)return;Mt.setup($,q,Rt,Z,Ut);let Be,Fe=et;if(Ut!==null&&(Be=y.get(Ut),Fe=bt,Fe.setIndex(Be)),$.isMesh)q.wireframe===!0?(At.setLineWidth(q.wireframeLinewidth*ye()),Fe.setMode(z.LINES)):Fe.setMode(z.TRIANGLES);else if($.isLine){let cn=q.linewidth;cn===void 0&&(cn=1),At.setLineWidth(cn*ye()),$.isLineSegments?Fe.setMode(z.LINES):$.isLineLoop?Fe.setMode(z.LINE_LOOP):Fe.setMode(z.LINE_STRIP)}else $.isPoints?Fe.setMode(z.POINTS):$.isSprite&&Fe.setMode(z.TRIANGLES);if($.isBatchedMesh)if(de.get("WEBGL_multi_draw"))Fe.renderMultiDraw($._multiDrawStarts,$._multiDrawCounts,$._multiDrawCount);else{let cn=$._multiDrawStarts,Ht=$._multiDrawCounts,_n=$._multiDrawCount,Pe=Ut?y.get(Ut).bytesPerElement:1,hs=Wt.get(q).currentProgram.getUniforms();for(let hn=0;hn<_n;hn++)hs.setValue(z,"_gl_DrawID",hn),Fe.render(cn[hn]/Pe,Ht[hn])}else if($.isInstancedMesh)Fe.renderInstances(zt,qe,$.count);else if(Z.isInstancedBufferGeometry){let cn=Z._maxInstanceCount!==void 0?Z._maxInstanceCount:1/0,Ht=Math.min(Z.instanceCount,cn);Fe.renderInstances(zt,qe,Ht)}else Fe.render(zt,qe)};function Qt(b,B,Z,q){O!==null&&b.isNodeMaterial&&O.setObject(q,b),ft===!0&&st.setState(b,Z,!1),b.transparent===!0&&b.side===In&&b.forceSinglePass===!1?(b.side=ln,b.needsUpdate=!0,tt(b,B,q),b.side=es,b.needsUpdate=!0,tt(b,B,q),b.side=In):tt(b,B,q)}this.compile=function(b,B,Z=null){Z===null&&(Z=b),O!==null&&O.renderStart(b,B,Z),T=it.get(Z),T.init(B),v.push(T),Z.traverseVisible(function($){$.isLight&&$.layers.test(B.layers)&&(T.pushLight($),$.castShadow&&T.pushShadow($))}),b!==Z&&b.traverseVisible(function($){$.isLight&&$.layers.test(B.layers)&&(T.pushLight($),$.castShadow&&T.pushShadow($))}),T.setupLights(),O!==null&&O.updateLights(T.state.lightsArray),Pt=this.localClippingEnabled,ft=st.init(this.clippingPlanes,Pt),ft===!0&&st.setGlobalState(this.clippingPlanes,B),O!==null&&vt.render(T.state.shadowsArray,Z,B);let q=new Set;return b.traverse(function($){if(!($.isMesh||$.isPoints||$.isLine||$.isSprite))return;let Tt=$.material;if(Tt)if(Array.isArray(Tt))for(let Ft=0;Ft<Tt.length;Ft++){let Rt=Tt[Ft];Qt(Rt,Z,B,$),q.add(Rt)}else Qt(Tt,Z,B,$),q.add(Tt)}),T=v.pop(),O!==null&&O.renderEnd(),q},this.compileAsync=function(b,B,Z=null){let q=this.compile(b,B,Z);return new Promise($=>{function Tt(){if(q.forEach(function(Ft){let Ut=Wt.get(Ft).currentProgram;(Ut===void 0||Ut.isReady())&&q.delete(Ft)}),q.size===0){$(b);return}setTimeout(Tt,10)}de.get("KHR_parallel_shader_compile")!==null?Tt():setTimeout(Tt,10)})};let re=null;function Oe(b){re&&re(b)}function Xe(){Fn.stop()}function rn(){Fn.start()}let Fn=new Fd;Fn.setAnimationLoop(Oe),typeof self<"u"&&Fn.setContext(self),this.setAnimationLoop=function(b){re=b,pt.setAnimationLoop(b),b===null?Fn.stop():Fn.start()},pt.addEventListener("sessionstart",Xe),pt.addEventListener("sessionend",rn),this.render=function(b,B){if(B!==void 0&&B.isCamera!==!0){ne("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(R===!0)return;O!==null&&O.renderStart(b,B);let Z=pt.enabled===!0&&pt.isPresenting===!0,q=A!==null&&(k===null||Z)&&A.begin(E,k);if(b.matrixWorldAutoUpdate===!0&&b.updateMatrixWorld(),B.parent===null&&B.matrixWorldAutoUpdate===!0&&B.updateMatrixWorld(),pt.enabled===!0&&pt.isPresenting===!0&&(A===null||A.isCompositing()===!1)&&(pt.cameraAutoUpdate===!0&&pt.updateCamera(B),B=pt.getCamera()),b.isScene===!0&&b.onBeforeRender(E,b,B,k),T=it.get(b,v.length),T.init(B),T.state.textureUnits=Jt.getTextureUnits(),v.push(T),yt.multiplyMatrices(B.projectionMatrix,B.matrixWorldInverse),B.isArrayCamera?ht.setFromArrayCamera(B):lt.setFromProjectionMatrix(yt,Bn,B.reversedDepth),Pt=this.localClippingEnabled,ft=st.init(this.clippingPlanes,Pt),C=ct.get(b,p.length),C.init(),p.push(C),this.info.render.frame++,pt.enabled===!0&&pt.isPresenting===!0){let Ft=E.xr.getDepthSensingMesh();Ft!==null&&Ue(Ft,B,-1/0,E.sortObjects)}Ue(b,B,0,E.sortObjects),C.finish(),O!==null&&O.updateLights(T.state.lightsArray),E.sortObjects===!0&&C.sort(Ot,xe),Zt=pt.enabled===!1||pt.isPresenting===!1||pt.hasDepthSensing()===!1,Zt&&F.addToRenderList(C,b),this.info.autoReset===!0&&this.info.reset(),ft===!0&&st.beginShadows();let $=T.state.shadowsArray;if(vt.render($,b,B),ft===!0&&st.endShadows(),(q&&A.hasRenderPass())===!1){let Ft=C.opaque,Rt=C.transmissive;if(T.setupLights(),B.isArrayCamera){let Ut=B.cameras;if(Rt.length>0)for(let qt=0,le=Ut.length;qt<le;qt++){let Me=Ut[qt];Tr(Ft,Rt,b,Me)}Zt&&F.render(b);for(let qt=0,le=Ut.length;qt<le;qt++){let Me=Ut[qt];$o(C,b,Me,Me.viewport)}}else Rt.length>0&&Tr(Ft,Rt,b,B),Zt&&F.render(b),$o(C,b,B)}k!==null&&I===0&&(Jt.updateMultisampleRenderTarget(k),Jt.updateRenderTargetMipmap(k)),q&&A.end(E),b.isScene===!0&&b.onAfterRender(E,b,B),Mt.resetDefaultState(),V=-1,K=null,v.pop(),v.length>0?(T=v[v.length-1],Jt.setTextureUnits(T.state.textureUnits),ft===!0&&st.setGlobalState(E.clippingPlanes,T.state.camera)):T=null,p.pop(),p.length>0?C=p[p.length-1]:C=null,O!==null&&O.renderEnd()};function Ue(b,B,Z,q){if(b.visible===!1)return;if(b.layers.test(B.layers)){if(b.isGroup)Z=b.renderOrder;else if(b.isLOD)b.autoUpdate===!0&&b.update(B);else if(b.isLight)T.pushLight(b),b.castShadow&&T.pushShadow(b);else if(b.isSprite){let Ft=B.isArrayCamera?ht:lt;if(!b.frustumCulled||b.intersectsFrustum(Ft)){q&&Bt.setFromMatrixPosition(b.matrixWorld).applyMatrix4(yt);let Rt=dt.update(b),Ut=b.material;Ut.visible&&C.push(b,Rt,Ut,Z,Bt.z,null,B)}}else if(b.isMesh||b.isLine||b.isPoints){let Ft=B.isArrayCamera?ht:lt;if(!b.frustumCulled||b.intersectsFrustum(Ft)){let Rt=dt.update(b),Ut=b.material;if(q&&(b.boundingSphere!==void 0?(b.boundingSphere===null&&b.computeBoundingSphere(),Bt.copy(b.boundingSphere.center)):(Rt.boundingSphere===null&&Rt.computeBoundingSphere(),Bt.copy(Rt.boundingSphere.center)),Bt.applyMatrix4(b.matrixWorld).applyMatrix4(yt)),Array.isArray(Ut)){let qt=Rt.groups;for(let le=0,Me=qt.length;le<Me;le++){let zt=qt[le],Se=Ut[zt.materialIndex];Se&&Se.visible&&C.push(b,Rt,Se,Z,Bt.z,zt,B)}}else Ut.visible&&C.push(b,Rt,Ut,Z,Bt.z,null,B)}}}let Tt=b.children;for(let Ft=0,Rt=Tt.length;Ft<Rt;Ft++)Ue(Tt[Ft],B,Z,q)}function $o(b,B,Z,q){let{opaque:$,transmissive:Tt,transparent:Ft}=b;T.setupLightsView(Z),ft===!0&&st.setGlobalState(E.clippingPlanes,Z),q&&At.viewport(at.copy(q)),$.length>0&&ii($,B,Z),Tt.length>0&&ii(Tt,B,Z),Ft.length>0&&ii(Ft,B,Z),At.buffers.depth.setTest(!0),At.buffers.depth.setMask(!0),At.buffers.color.setMask(!0),At.setPolygonOffset(!1)}function Tr(b,B,Z,q){if((Z.isScene===!0?Z.overrideMaterial:null)!==null)return;if(T.state.transmissionRenderTarget[q.id]===void 0){let zt=de.has("EXT_color_buffer_half_float")||de.has("EXT_color_buffer_float");T.state.transmissionRenderTarget[q.id]=new Rn(1,1,{generateMipmaps:!0,type:zt?Jn:wn,minFilter:Pi,samples:Math.max(4,we.samples),stencilBuffer:r,resolveDepthBuffer:!1,resolveStencilBuffer:!1,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,colorSpace:be.workingColorSpace})}let Tt=T.state.transmissionRenderTarget[q.id],Ft=q.viewport||at;Tt.setSize(Ft.z*E.transmissionResolutionScale,Ft.w*E.transmissionResolutionScale);let Rt=E.getRenderTarget(),Ut=E.getActiveCubeFace(),qt=E.getActiveMipmapLevel();E.setRenderTarget(Tt),E.getClearColor(j),wt=E.getClearAlpha(),wt<1&&E.setClearColor(16777215,.5),E.clear(),Zt&&F.render(Z);let le=E.toneMapping;E.toneMapping=fi;let Me=q.viewport;if(q.viewport!==void 0&&(q.viewport=void 0),T.setupLightsView(q),ft===!0&&st.setGlobalState(E.clippingPlanes,q),ii(b,Z,q),Jt.updateMultisampleRenderTarget(Tt),Jt.updateRenderTargetMipmap(Tt),de.has("WEBGL_multisampled_render_to_texture")===!1){let zt=!1;for(let Se=0,qe=B.length;Se<qe;Se++){let Be=B[Se],{object:Fe,geometry:cn,material:Ht,group:_n}=Be;if(Ht.side===In&&Fe.layers.test(q.layers)){let Pe=Ht.side;Ht.side=ln,Ht.needsUpdate=!0,G(Fe,Z,q,cn,Ht,_n),Ht.side=Pe,Ht.needsUpdate=!0,zt=!0}}zt===!0&&(Jt.updateMultisampleRenderTarget(Tt),Jt.updateRenderTargetMipmap(Tt))}E.setRenderTarget(Rt,Ut,qt),E.setClearColor(j,wt),Me!==void 0&&(q.viewport=Me),E.toneMapping=le}function ii(b,B,Z){let q=B.isScene===!0?B.overrideMaterial:null;for(let $=0,Tt=b.length;$<Tt;$++){let Ft=b[$],{object:Rt,geometry:Ut,group:qt}=Ft,le=Ft.material;le.allowOverride===!0&&q!==null&&(le=q),Rt.layers.test(Z.layers)&&G(Rt,B,Z,Ut,le,qt)}}function G(b,B,Z,q,$,Tt){O!==null&&$.isNodeMaterial&&O.setObject(b,$),b.onBeforeRender(E,B,Z,q,$,Tt),b.modelViewMatrix.multiplyMatrices(Z.matrixWorldInverse,b.matrixWorld),b.normalMatrix.getNormalMatrix(b.modelViewMatrix),$.onBeforeRender(E,B,Z,q,b,Tt),$.transparent===!0&&$.side===In&&$.forceSinglePass===!1?($.side=ln,$.needsUpdate=!0,E.renderBufferDirect(Z,B,q,$,b,Tt),$.side=es,$.needsUpdate=!0,E.renderBufferDirect(Z,B,q,$,b,Tt),$.side=In):E.renderBufferDirect(Z,B,q,$,b,Tt),b.onAfterRender(E,B,Z,q,$,Tt)}function nt(b){let B=0;for(let Z of b)Z.texture!==null&&B++;return B}function tt(b,B,Z){B.isScene!==!0&&(B=fe);let q=Wt.get(b),$=T.state.lights,Tt=T.state.shadowsArray,Ft=$.state.version,Rt=rt.getParameters(b,$.state,Tt,B,Z,T.state.lightProbeGridArray),Ut=rt.getProgramCacheKey(Rt),qt=q.programs;q.environment=b.isMeshStandardMaterial||b.isMeshLambertMaterial||b.isMeshPhongMaterial?B.environment:null,q.fog=B.fog;let le=b.isMeshStandardMaterial||b.isMeshLambertMaterial&&!b.envMap||b.isMeshPhongMaterial&&!b.envMap;q.envMap=L.get(b.envMap||q.environment,le),q.envMapRotation=q.environment!==null&&b.envMap===null?B.environmentRotation:b.envMapRotation,qt===void 0&&(b.addEventListener("dispose",X),qt=new Map,q.programs=qt,q.programVariants=new Map);let Me=qt.get(Ut);if(Me!==void 0){if(q.currentProgram===Me&&q.lightsStateVersion===Ft)return Ct(b,Rt),Me}else Rt.uniforms=rt.getUniforms(b),O!==null&&b.isNodeMaterial&&O.build(b,Z,Rt),b.onBeforeCompile(Rt,E),Me=rt.acquireProgram(Rt,Ut),qt.set(Ut,Me),q.uniforms=Rt.uniforms;let zt=q.uniforms;return(!b.isShaderMaterial&&!b.isRawShaderMaterial||b.clipping===!0)&&(zt.clippingPlanes=st.uniform),Ct(b,Rt),q.needsLights=ve(b),q.lightsStateVersion=Ft,q.needsLights&&(zt.ambientLightColor.value=$.state.ambient,zt.lightProbe.value=$.state.probe,zt.sunLights.value=$.state.sun,zt.sunLightShadows.value=$.state.sunShadow,zt.directionalLights.value=$.state.directional,zt.directionalLightShadows.value=$.state.directionalShadow,zt.spotLights.value=$.state.spot,zt.spotLightShadows.value=$.state.spotShadow,zt.rectAreaLights.value=$.state.rectArea,zt.ltc_1.value=$.state.rectAreaLTC1,zt.ltc_2.value=$.state.rectAreaLTC2,zt.pointLights.value=$.state.point,zt.pointLightShadows.value=$.state.pointShadow,zt.hemisphereLights.value=$.state.hemi,zt.sunShadowMatrix.value=$.state.sunShadowMatrix,zt.sunShadowCascade.value=$.state.sunShadowCascade,zt.directionalShadowMatrix.value=$.state.directionalShadowMatrix,zt.spotLightMatrix.value=$.state.spotLightMatrix,zt.spotLightMap.value=$.state.spotLightMap,zt.pointShadowMatrix.value=$.state.pointShadowMatrix),q.numLightProbeGrids=nt(T.state.lightProbeGridArray),q.currentProgram=Me,q.uniformsList=null,Me}function ut(b,B,Z,q,$){let Tt=Wt.get(b),Ft=Tt.currentProgram.id+","+q+","+$,Rt=Tt.programVariants.get(Ft);return Rt===void 0?(Rt=tt(b,B,Z),Tt.programVariants.set(Ft,Rt)):(Tt.currentProgram=Rt,Tt.uniformsList=null,Tt.outputColorSpace=q,Tt.toneMapping=$),Rt}function Lt(b){if(b.uniformsList===null){let B=b.currentProgram.getUniforms();b.uniformsList=mr.seqWithValue(B.seq,b.uniforms)}return b.uniformsList}function Ct(b,B){let Z=Wt.get(b);Z.outputColorSpace=B.outputColorSpace,Z.batching=B.batching,Z.batchingColor=B.batchingColor,Z.instancing=B.instancing,Z.instancingColor=B.instancingColor,Z.instancingMorph=B.instancingMorph,Z.skinning=B.skinning,Z.morphTargets=B.morphTargets,Z.morphNormals=B.morphNormals,Z.morphColors=B.morphColors,Z.morphTargetsCount=B.morphTargetsCount,Z.numClippingPlanes=B.numClippingPlanes,Z.numIntersection=B.numClipIntersection,Z.vertexAlphas=B.vertexAlphas,Z.vertexTangents=B.vertexTangents,Z.toneMapping=B.toneMapping}function kt(b,B,Z,q,$){B.isScene!==!0&&(B=fe),Jt.resetTextureUnits();let Tt=B.fog,Ft=q.isMeshStandardMaterial||q.isMeshLambertMaterial||q.isMeshPhongMaterial?B.environment:null,Rt=k===null?E.outputColorSpace:k.isXRRenderTarget===!0?k.texture.colorSpace:be.workingColorSpace,Ut=q.isMeshStandardMaterial||q.isMeshLambertMaterial&&!q.envMap||q.isMeshPhongMaterial&&!q.envMap,qt=L.get(q.envMap||Ft,Ut),le=q.vertexColors===!0&&!!Z.attributes.color&&Z.attributes.color.itemSize===4,Me=!!Z.attributes.tangent&&(!!q.normalMap||q.anisotropy>0),zt=!!Z.morphAttributes.position,Se=!!Z.morphAttributes.normal,qe=!!Z.morphAttributes.color,Be=fi;q.toneMapped&&(k===null||k.isXRRenderTarget===!0)&&(Be=E.toneMapping);let Fe=Z.morphAttributes.position||Z.morphAttributes.normal||Z.morphAttributes.color,cn=Fe!==void 0?Fe.length:0,Ht=Wt.get(q),_n=T.state.lights;if(ft===!0&&(Pt===!0||b!==K)){let Ge=b===K&&q.id===V;st.setState(q,b,Ge)}let Pe=!1,hs=!1;q.version===Ht.__version?Ht.needsLights&&Ht.lightsStateVersion!==_n.state.version||$.isBatchedMesh&&Ht.batching===!1||!$.isBatchedMesh&&Ht.batching===!0||$.isBatchedMesh&&Ht.batchingColor===!0&&$._colorsTexture===null||$.isBatchedMesh&&Ht.batchingColor===!1&&$._colorsTexture!==null||$.isInstancedMesh&&Ht.instancing===!1||!$.isInstancedMesh&&Ht.instancing===!0||$.isSkinnedMesh&&Ht.skinning===!1||!$.isSkinnedMesh&&Ht.skinning===!0||$.isInstancedMesh&&Ht.instancingColor===!0&&$.instanceColor===null||$.isInstancedMesh&&Ht.instancingColor===!1&&$.instanceColor!==null||$.isInstancedMesh&&Ht.instancingMorph===!0&&$.morphTexture===null||$.isInstancedMesh&&Ht.instancingMorph===!1&&$.morphTexture!==null||Ht.envMap!==qt||q.fog===!0&&Ht.fog!==Tt||Ht.numClippingPlanes!==void 0&&(Ht.numClippingPlanes!==st.numPlanes||Ht.numIntersection!==st.numIntersection)||Ht.vertexAlphas!==le||Ht.vertexTangents!==Me||Ht.morphTargets!==zt||Ht.morphNormals!==Se||Ht.morphColors!==qe||Ht.morphTargetsCount!==cn||Ht.numLightProbeGrids!==nt(T.state.lightProbeGridArray)?Pe=!0:(Ht.outputColorSpace!==Rt||Ht.toneMapping!==Be)&&(hs=!0):(Pe=!0,Ht.__version=q.version);let hn=Ht.currentProgram;(Pe===!0||hs===!0)&&(hn=hs===!0?ut(q,B,$,Rt,Be):tt(q,B,$),O&&q.isNodeMaterial&&O.onUpdateProgram(q,hn,Ht));let Zo=!1,Fi=!1,us=!1,Re=hn.getUniforms(),on=Ht.uniforms;if(At.useProgram(hn.program)&&(Zo=!0,Fi=!0,us=!0),q.id!==V&&(V=q.id,Fi=!0),Zo||K!==b){At.buffers.depth.getReversed()&&b.reversedDepth!==!0&&(b._reversedDepth=!0,b.updateProjectionMatrix()),Re.setValue(z,"projectionMatrix",b.projectionMatrix),Re.setValue(z,"viewMatrix",b.matrixWorldInverse);let je=Re.map.cameraPosition;je!==void 0&&je.setValue(z,ee.setFromMatrixPosition(b.matrixWorld)),we.logarithmicDepthBuffer&&Re.setValue(z,"logDepthBufFC",2/(Math.log(b.far+1)/Math.LN2)),(q.isMeshPhongMaterial||q.isMeshToonMaterial||q.isMeshLambertMaterial||q.isMeshBasicMaterial||q.isMeshStandardMaterial||q.isShaderMaterial)&&Re.setValue(z,"isOrthographic",b.isOrthographicCamera===!0),K!==b&&(K=b,Fi=!0,us=!0)}if(Ht.needsLights&&(_n.state.sunShadowMap.length>0&&Re.setValue(z,"sunShadowMap",_n.state.sunShadowMap,Jt),_n.state.directionalShadowMap.length>0&&Re.setValue(z,"directionalShadowMap",_n.state.directionalShadowMap,Jt),_n.state.spotShadowMap.length>0&&Re.setValue(z,"spotShadowMap",_n.state.spotShadowMap,Jt),_n.state.pointShadowMap.length>0&&Re.setValue(z,"pointShadowMap",_n.state.pointShadowMap,Jt)),$.isSkinnedMesh){Re.setOptional(z,$,"bindMatrix"),Re.setOptional(z,$,"bindMatrixInverse");let Ge=$.skeleton;Ge&&(Ge.boneTexture===null&&Ge.computeBoneTexture(),Re.setValue(z,"boneTexture",Ge.boneTexture,Jt))}$.isBatchedMesh&&(Re.setOptional(z,$,"batchingTexture"),Re.setValue(z,"batchingTexture",$._matricesTexture,Jt),Re.setOptional(z,$,"batchingIdTexture"),Re.setValue(z,"batchingIdTexture",$._indirectTexture,Jt),Re.setOptional(z,$,"batchingColorTexture"),$._colorsTexture!==null&&Re.setValue(z,"batchingColorTexture",$._colorsTexture,Jt));let Vn=Z.morphAttributes;if((Vn.position!==void 0||Vn.normal!==void 0||Vn.color!==void 0)&&ot.update($,Z,hn),(Fi||Ht.receiveShadow!==$.receiveShadow)&&(Ht.receiveShadow=$.receiveShadow,Re.setValue(z,"receiveShadow",$.receiveShadow)),(q.isMeshStandardMaterial||q.isMeshLambertMaterial||q.isMeshPhongMaterial)&&q.envMap===null&&B.environment!==null&&(on.envMapIntensity.value=B.environmentIntensity),on.dfgLUT!==void 0&&(on.dfgLUT.value=Wy()),Fi){if(Re.setValue(z,"toneMappingExposure",E.toneMappingExposure),Ht.needsLights&&me(on,us),Tt&&q.fog===!0&&St.refreshFogUniforms(on,Tt),St.refreshMaterialUniforms(on,q,Et,Vt,T.state.transmissionRenderTarget[b.id]),Ht.needsLights&&Ht.numLightProbeGrids>0){let Ge=M,je=0;for(let gi of T.state.lightProbeGridArray)gi.texture!==null&&(Ge.textures[je]=gi.texture,Ge.min[je]=gi.boundingBox.min,Ge.max[je]=gi.boundingBox.max,Ge.resolution[je]=gi.resolution,je++);for(let gi in Ge)Ge[gi].length=je;on.probesSH.value=Ge.textures,on.probesMin.value=Ge.min,on.probesMax.value=Ge.max,on.probesResolution.value=Ge.resolution}mr.upload(z,Lt(Ht),on,Jt)}if(q.isShaderMaterial&&q.uniformsNeedUpdate===!0&&(mr.upload(z,Lt(Ht),on,Jt),q.uniformsNeedUpdate=!1),q.isSpriteMaterial&&Re.setValue(z,"center",$.center),Re.setValue(z,"modelViewMatrix",$.modelViewMatrix),Re.setValue(z,"normalMatrix",$.normalMatrix),Re.setValue(z,"modelMatrix",$.matrixWorld),q.uniformsGroups!==void 0){let Ge=q.uniformsGroups;for(let je=0,gi=Ge.length;je<gi;je++){let Pu=Ge[je];Gt.update(Pu,hn),Gt.bind(Pu,hn)}}return hn}function me(b,B){b.ambientLightColor.needsUpdate=B,b.lightProbe.needsUpdate=B,b.sunLights.needsUpdate=B,b.sunLightShadows.needsUpdate=B,b.directionalLights.needsUpdate=B,b.directionalLightShadows.needsUpdate=B,b.pointLights.needsUpdate=B,b.pointLightShadows.needsUpdate=B,b.spotLights.needsUpdate=B,b.spotLightShadows.needsUpdate=B,b.rectAreaLights.needsUpdate=B,b.hemisphereLights.needsUpdate=B}function ve(b){return b.isMeshLambertMaterial||b.isMeshToonMaterial||b.isMeshPhongMaterial||b.isMeshStandardMaterial||b.isShadowMaterial||b.isShaderMaterial&&b.lights===!0}this.getActiveCubeFace=function(){return U},this.getActiveMipmapLevel=function(){return I},this.getRenderTarget=function(){return k},this.setRenderTargetTextures=function(b,B,Z){let q=Wt.get(b);q.__autoAllocateDepthBuffer=b.resolveDepthBuffer===!1,q.__autoAllocateDepthBuffer===!1&&(q.__useRenderToTexture=!1),Wt.get(b.texture).__webglTexture=B,Wt.get(b.depthTexture).__webglTexture=q.__autoAllocateDepthBuffer?void 0:Z,q.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(b,B){let Z=Wt.get(b);Z.__webglFramebuffer=B,Z.__useDefaultFramebuffer=B===void 0},this.setRenderTarget=function(b,B=0,Z=0){k=b,U=B,I=Z;let q=null,$=!1,Tt=!1;if(b){let Rt=Wt.get(b);if(Rt.__useDefaultFramebuffer!==void 0){At.bindFramebuffer(z.FRAMEBUFFER,Rt.__webglFramebuffer),at.copy(b.viewport),_t.copy(b.scissor),Nt=b.scissorTest,At.viewport(at),At.scissor(_t),At.setScissorTest(Nt),V=-1;return}else if(Rt.__webglFramebuffer===void 0)Jt.setupRenderTarget(b);else if(Rt.__hasExternalTextures)Jt.rebindTextures(b,Wt.get(b.texture).__webglTexture,Wt.get(b.depthTexture).__webglTexture);else if(b.depthBuffer){let le=b.depthTexture;if(Rt.__boundDepthTexture!==le){if(le!==null&&Wt.has(le)&&(b.width!==le.image.width||b.height!==le.image.height))throw new Error("THREE.WebGLRenderer: Attached DepthTexture is initialized to the incorrect size.");Jt.setupDepthRenderbuffer(b)}}let Ut=b.texture;(Ut.isData3DTexture||Ut.isDataArrayTexture||Ut.isCompressedArrayTexture)&&(Tt=!0);let qt=Wt.get(b).__webglFramebuffer;b.isWebGLCubeRenderTarget?(Array.isArray(qt[B])?q=qt[B][Z]:q=qt[B],$=!0):b.samples>0&&Jt.useMultisampledRTT(b)===!1?q=Wt.get(b).__webglMultisampledFramebuffer:Array.isArray(qt)?q=qt[Z]:q=qt,at.copy(b.viewport),_t.copy(b.scissor),Nt=b.scissorTest}else at.copy($t).multiplyScalar(Et).floor(),_t.copy(te).multiplyScalar(Et).floor(),Nt=ue;if(Z!==0&&(q=H),At.bindFramebuffer(z.FRAMEBUFFER,q)&&At.drawBuffers(b,q),At.viewport(at),At.scissor(_t),At.setScissorTest(Nt),$){let Rt=Wt.get(b.texture);z.framebufferTexture2D(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_CUBE_MAP_POSITIVE_X+B,Rt.__webglTexture,Z)}else if(Tt){let Rt=B;for(let Ut=0;Ut<b.textures.length;Ut++){let qt=Wt.get(b.textures[Ut]);z.framebufferTextureLayer(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0+Ut,qt.__webglTexture,Z,Rt)}}else if(b!==null&&Z!==0){let Rt=Wt.get(b.texture);z.framebufferTexture2D(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,Rt.__webglTexture,Z)}V=-1};function pe(b){let B=Wt.get(b);return(B.__readFormat!==b.format||B.__readType!==b.type)&&(B.__readFormat=b.format,B.__readType=b.type,B.__formatReadable=we.textureFormatReadable(b.format),B.__typeReadable=we.textureTypeReadable(b.type)),B}this.readRenderTargetPixels=function(b,B,Z,q,$,Tt,Ft,Rt=0){if(!(b&&b.isWebGLRenderTarget)){ne("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let Ut=Wt.get(b).__webglFramebuffer;if(b.isWebGLCubeRenderTarget&&Ft!==void 0&&(Ut=Ut[Ft],Array.isArray(Ut)&&(Ut=Ut[0])),Ut){At.bindFramebuffer(z.FRAMEBUFFER,Ut);try{let qt=b.textures[Rt],le=qt.format,Me=qt.type;b.textures.length>1&&z.readBuffer(z.COLOR_ATTACHMENT0+Rt);let zt=pe(qt);if(zt.__formatReadable===!1){ne("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(zt.__typeReadable===!1){ne("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}B>=0&&B<=b.width-q&&Z>=0&&Z<=b.height-$&&z.readPixels(B,Z,q,$,gt.convert(le),gt.convert(Me),Tt)}finally{let qt=k!==null?Wt.get(k).__webglFramebuffer:null;At.bindFramebuffer(z.FRAMEBUFFER,qt)}}},this.readRenderTargetPixelsAsync=async function(b,B,Z,q,$,Tt,Ft,Rt=0){if(!(b&&b.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let Ut=Wt.get(b).__webglFramebuffer;if(b.isWebGLCubeRenderTarget&&Ft!==void 0&&(Ut=Ut[Ft],Array.isArray(Ut)&&(Ut=Ut[0])),Ut)if(B>=0&&B<=b.width-q&&Z>=0&&Z<=b.height-$){At.bindFramebuffer(z.FRAMEBUFFER,Ut);let qt=b.textures[Rt],le=qt.format,Me=qt.type;b.textures.length>1&&z.readBuffer(z.COLOR_ATTACHMENT0+Rt);let zt=pe(qt);if(zt.__formatReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(zt.__typeReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let Se=z.createBuffer();z.bindBuffer(z.PIXEL_PACK_BUFFER,Se),z.bufferData(z.PIXEL_PACK_BUFFER,Tt.byteLength,z.STREAM_READ),z.readPixels(B,Z,q,$,gt.convert(le),gt.convert(Me),0),z.bindBuffer(z.PIXEL_PACK_BUFFER,null);let qe=k!==null?Wt.get(k).__webglFramebuffer:null;At.bindFramebuffer(z.FRAMEBUFFER,qe);let Be=z.fenceSync(z.SYNC_GPU_COMMANDS_COMPLETE,0);return z.flush(),await sd(z,Be,4),z.bindBuffer(z.PIXEL_PACK_BUFFER,Se),z.getBufferSubData(z.PIXEL_PACK_BUFFER,0,Tt),z.bindBuffer(z.PIXEL_PACK_BUFFER,null),z.deleteBuffer(Se),z.deleteSync(Be),Tt}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")},this.copyFramebufferToTexture=function(b,B=null,Z=0){let q=Math.pow(2,-Z),$=Math.floor(b.image.width*q),Tt=Math.floor(b.image.height*q),Ft=B!==null?B.x:0,Rt=B!==null?B.y:0;Jt.setTexture2D(b,0),z.copyTexSubImage2D(z.TEXTURE_2D,Z,0,0,Ft,Rt,$,Tt),At.unbindTexture()},this.copyTextureToTexture=function(b,B,Z=null,q=null,$=0,Tt=0){let Ft,Rt,Ut,qt,le,Me,zt,Se,qe,Be=b.isCompressedTexture?b.mipmaps[Tt]:b.image;if(Z!==null)Ft=Z.max.x-Z.min.x,Rt=Z.max.y-Z.min.y,Ut=Z.isBox3?Z.max.z-Z.min.z:1,qt=Z.min.x,le=Z.min.y,Me=Z.isBox3?Z.min.z:0;else{let Re=Math.pow(2,-$);Ft=Math.floor(Be.width*Re),Rt=Math.floor(Be.height*Re),b.isDataArrayTexture?Ut=Be.depth:b.isData3DTexture?Ut=Math.floor(Be.depth*Re):Ut=1,qt=0,le=0,Me=0}q!==null?(zt=q.x,Se=q.y,qe=q.z):(zt=0,Se=0,qe=0);let Fe=gt.convert(B.format),cn=gt.convert(B.type),Ht;B.isData3DTexture?(Jt.setTexture3D(B,0),Ht=z.TEXTURE_3D):B.isDataArrayTexture||B.isCompressedArrayTexture?(Jt.setTexture2DArray(B,0),Ht=z.TEXTURE_2D_ARRAY):(Jt.setTexture2D(B,0),Ht=z.TEXTURE_2D),At.activeTexture(z.TEXTURE0),At.pixelStorei(z.UNPACK_FLIP_Y_WEBGL,B.flipY),At.pixelStorei(z.UNPACK_PREMULTIPLY_ALPHA_WEBGL,B.premultiplyAlpha),At.pixelStorei(z.UNPACK_ALIGNMENT,B.unpackAlignment);let _n=At.getParameter(z.UNPACK_ROW_LENGTH),Pe=At.getParameter(z.UNPACK_IMAGE_HEIGHT),hs=At.getParameter(z.UNPACK_SKIP_PIXELS),hn=At.getParameter(z.UNPACK_SKIP_ROWS),Zo=At.getParameter(z.UNPACK_SKIP_IMAGES);At.pixelStorei(z.UNPACK_ROW_LENGTH,Be.width),At.pixelStorei(z.UNPACK_IMAGE_HEIGHT,Be.height),At.pixelStorei(z.UNPACK_SKIP_PIXELS,qt),At.pixelStorei(z.UNPACK_SKIP_ROWS,le),At.pixelStorei(z.UNPACK_SKIP_IMAGES,Me);let Fi=b.isDataArrayTexture||b.isData3DTexture,us=B.isDataArrayTexture||B.isData3DTexture;if(b.isDepthTexture){let Re=Wt.get(b),on=Wt.get(B),Vn=Wt.get(Re.__renderTarget),Ge=Wt.get(on.__renderTarget);At.bindFramebuffer(z.READ_FRAMEBUFFER,Vn.__webglFramebuffer),At.bindFramebuffer(z.DRAW_FRAMEBUFFER,Ge.__webglFramebuffer);for(let je=0;je<Ut;je++)Fi&&(z.framebufferTextureLayer(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,Wt.get(b).__webglTexture,$,Me+je),z.framebufferTextureLayer(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,Wt.get(B).__webglTexture,Tt,qe+je)),z.blitFramebuffer(qt,le,qt+Ft,le+Rt,zt,Se,zt+Ft,Se+Rt,z.DEPTH_BUFFER_BIT,z.NEAREST);At.bindFramebuffer(z.READ_FRAMEBUFFER,null),At.bindFramebuffer(z.DRAW_FRAMEBUFFER,null)}else if($!==0||b.isRenderTargetTexture||Wt.has(b)){let Re=Wt.get(b),on=Wt.get(B);At.bindFramebuffer(z.READ_FRAMEBUFFER,N),At.bindFramebuffer(z.DRAW_FRAMEBUFFER,D);for(let Vn=0;Vn<Ut;Vn++)Fi?z.framebufferTextureLayer(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,Re.__webglTexture,$,Me+Vn):z.framebufferTexture2D(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,Re.__webglTexture,$),us?z.framebufferTextureLayer(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,on.__webglTexture,Tt,qe+Vn):z.framebufferTexture2D(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,on.__webglTexture,Tt),$!==0?z.blitFramebuffer(qt,le,qt+Ft,le+Rt,zt,Se,zt+Ft,Se+Rt,z.COLOR_BUFFER_BIT,z.NEAREST):us?z.copyTexSubImage3D(Ht,Tt,zt,Se,qe+Vn,qt,le,Ft,Rt):z.copyTexSubImage2D(Ht,Tt,zt,Se,qt,le,Ft,Rt);At.bindFramebuffer(z.READ_FRAMEBUFFER,null),At.bindFramebuffer(z.DRAW_FRAMEBUFFER,null)}else us?b.isDataTexture||b.isData3DTexture?z.texSubImage3D(Ht,Tt,zt,Se,qe,Ft,Rt,Ut,Fe,cn,Be.data):B.isCompressedArrayTexture?z.compressedTexSubImage3D(Ht,Tt,zt,Se,qe,Ft,Rt,Ut,Fe,Be.data):z.texSubImage3D(Ht,Tt,zt,Se,qe,Ft,Rt,Ut,Fe,cn,Be):b.isDataTexture?z.texSubImage2D(z.TEXTURE_2D,Tt,zt,Se,Ft,Rt,Fe,cn,Be.data):b.isCompressedTexture?z.compressedTexSubImage2D(z.TEXTURE_2D,Tt,zt,Se,Be.width,Be.height,Fe,Be.data):z.texSubImage2D(z.TEXTURE_2D,Tt,zt,Se,Ft,Rt,Fe,cn,Be);At.pixelStorei(z.UNPACK_ROW_LENGTH,_n),At.pixelStorei(z.UNPACK_IMAGE_HEIGHT,Pe),At.pixelStorei(z.UNPACK_SKIP_PIXELS,hs),At.pixelStorei(z.UNPACK_SKIP_ROWS,hn),At.pixelStorei(z.UNPACK_SKIP_IMAGES,Zo),Tt===0&&B.generateMipmaps===!0&&B.mipmapsAutoUpdate===!0&&z.generateMipmap(Ht),At.unbindTexture()},this.initRenderTarget=function(b){Wt.get(b).__webglFramebuffer===void 0&&Jt.setupRenderTarget(b)},this.initTexture=function(b){b.isCubeTexture?Jt.setTextureCube(b,0):b.isData3DTexture?Jt.setTexture3D(b,0):b.isDataArrayTexture||b.isCompressedArrayTexture?Jt.setTexture2DArray(b,0):Jt.setTexture2D(b,0),At.unbindTexture()},this.resetState=function(){U=0,I=0,k=null,At.reset(),Mt.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Bn}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(t){this._outputColorSpace=t;let e=this.getContext();e.drawingBufferColorSpace=be._getDrawingBufferColorSpace(t),e.unpackColorSpace=be._getUnpackColorSpace()}};var Ql=class extends ys{constructor(){super(),this.name="RoomEnvironment",this.position.y=-3.5;let t=new $n;t.deleteAttribute("uv");let e=new ui({side:ln}),i=new ui,s=new _o(16777215,900,28,2);s.position.set(.418,16.199,.3),this.add(s);let r=new Ae(t,e);r.position.set(-.757,13.219,.717),r.scale.set(31.713,28.305,28.591),this.add(r);let o=new vs(t,i,6),a=new Je;a.position.set(-10.906,2.009,1.846),a.rotation.set(0,-.195,0),a.scale.set(2.328,7.905,4.651),a.updateMatrix(),o.setMatrixAt(0,a.matrix),a.position.set(-5.607,-.754,-.758),a.rotation.set(0,.994,0),a.scale.set(1.97,1.534,3.955),a.updateMatrix(),o.setMatrixAt(1,a.matrix),a.position.set(6.167,.857,7.803),a.rotation.set(0,.561,0),a.scale.set(3.927,6.285,3.687),a.updateMatrix(),o.setMatrixAt(2,a.matrix),a.position.set(-2.017,.018,6.124),a.rotation.set(0,.333,0),a.scale.set(2.002,4.566,2.064),a.updateMatrix(),o.setMatrixAt(3,a.matrix),a.position.set(2.291,-.756,-2.621),a.rotation.set(0,-.286,0),a.scale.set(1.546,1.552,1.496),a.updateMatrix(),o.setMatrixAt(4,a.matrix),a.position.set(-2.193,-.369,-5.547),a.rotation.set(0,.516,0),a.scale.set(3.875,3.487,2.986),a.updateMatrix(),o.setMatrixAt(5,a.matrix),this.add(o);let l=new Ae(t,xr(50));l.position.set(-16.116,14.37,8.208),l.scale.set(.1,2.428,2.739),this.add(l);let c=new Ae(t,xr(50));c.position.set(-16.109,18.021,-8.207),c.scale.set(.1,2.425,2.751),this.add(c);let h=new Ae(t,xr(17));h.position.set(14.904,12.198,-1.832),h.scale.set(.15,4.265,6.331),this.add(h);let f=new Ae(t,xr(43));f.position.set(-.462,8.89,14.52),f.scale.set(4.38,5.441,.088),this.add(f);let u=new Ae(t,xr(20));u.position.set(3.235,11.486,-12.541),u.scale.set(2.5,2,.1),this.add(u);let d=new Ae(t,xr(100));d.position.set(0,20,0),d.scale.set(1,.1,1),this.add(d)}dispose(){let t=new Set;this.traverse(e=>{e.isMesh&&(t.add(e.geometry),t.add(e.material))});for(let e of t)e.dispose()}};function xr(n){return new uo({color:0,emissive:16777215,emissiveIntensity:n})}var ae=.028575,Ln=1.27,Hn=.635;var Dn=-.635,Is=.635,Rs={ball:.95,rail:.8,slide:.2,roll:.01,spin:10.9,grip:.2,keep:.3},ep=8.6,Yd=9.81,sn=2*.028575,ec=sn*sn,jl=.028575*.028575,$d=1e-9,Cs=1/200,Zd=526e6,Jd=.163,qy=.0365,tc=2e-6,Kd=6e-4,nc=.788010753606722,ic=.6156614753256583,Qd=.2419218955996677,jd=.9702957262759965,Uo=.1159/Math.sqrt(2),Yy=.1286/2,sc=.105,tp=.09,Mn=[],np=.058,$y=Uo/Math.sqrt(2)-.0254-np,ip=.055,Zy=.005+ip;for(let n of[1,-1])for(let t of[-1,0,1])if(t){let e=-$y/Math.sqrt(2);Mn.push({x:t*(1.27+e),y:n*(.635+e),r:np})}else Mn.push({x:0,y:n*(.635+Zy),r:ip});var rc=[],Oo=[];function Fo(n,t,e,i,s,r,o){let a=e-n,l=i-t,c=Math.sqrt(a*a+l*l);rc.push({ax:n,ay:t,tx:a/c,ty:l/c,l:c,nx:s,ny:r,nose:!!o})}for(let n of[1,-1]){let t=n*.635;for(let e of[1,-1]){let i=e*Yy,s=e*(1.27-Uo);Fo(i,t,s,t,0,-n,1),Oo.push([i,t],[s,t]),Fo(i,t,i-e*tp*Qd,t+n*tp*jd,-e*jd,-n*Qd),Fo(s,t,s+e*sc*nc,t+n*sc*ic,e*ic,-n*nc)}}for(let n of[1,-1]){let t=n*1.27;Fo(t,-(.635-Uo),t,.635-Uo,-n,0,1);for(let e of[1,-1]){let i=e*(.635-Uo);Oo.push([t,i]),Fo(t,i,t+n*sc*ic,i+e*sc*nc,-n*nc,e*ic)}}function sp(n=12e-5){let t=[],e=sn+n,i=e*Math.sqrt(3)/2;for(let s=0;s<5;s++)for(let r=0;r<=s;r++)t.push([.635+s*i,(r-s/2)*e]);return t}var cu=[-.635-.12,0],Jy=n=>n<0?-n:n,is=class n{constructor(t,e){this.n=16,this.t=0,this.steps=0,this.b=[];for(let s=0;s<16;s++)this.b.push(t[s]?{i:s,on:!0,x:t[s][0],y:t[s][1],vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1}:{i:s,on:!1,x:0,y:0,vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1});this.ev=[],this.first=null,this.crossed=!1,this.rail=!1,this.railed=0,this.pots=[],this.hits=0;let i=this.b[0];if(this.crossed=i.on&&i.x>-.635+$d,e&&i.on){let s=Math.sqrt(e.x*e.x+e.y*e.y)||1,r=e.x/s,o=e.y/s,a=e.v;i.vx=r*a,i.vy=o*a;let l=2.5*a/.028575;i.wy=r*l*e.b,i.wx=-o*l*e.b,i.wz=l*e.a,i.mv=!0}}get moving(){for(let t of this.b)if(t.on&&(t.vx!==0||t.vy!==0||t.wx!==0||t.wy!==0))return!0;return!1}energy(){let t=0;for(let e of this.b)e.on&&(t+=.5*(e.vx*e.vx+e.vy*e.vy)+.2*jl*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz));return t}note(t,e){this.ev.push({k:t,t:this.t,...e})}friction(t,e){let i=t.vx-.028575*t.wy,s=t.vy+.028575*t.wx,r=Math.sqrt(i*i+s*s),o=Rs.slide*Yd*e,a=e;if(r>1e-7){let c=3.5*o,h=c>=r?1:c/r,f=2/7*h;t.vx-=f*i,t.vy-=f*s,t.wy+=f*2.5*i/.028575,t.wx-=f*2.5*s/.028575,a=c>=r?e*(1-r/c):0}if(a>0){let c=Math.sqrt(t.vx*t.vx+t.vy*t.vy),h=Rs.roll*Yd*a;if(c<=h)t.vx=t.vy=t.wx=t.wy=0;else{let f=1-h/c;t.vx*=f,t.vy*=f,t.wy=t.vx/.028575,t.wx=-t.vy/.028575}}let l=Rs.spin*e;t.wz=Jy(t.wz)<=l?0:t.wz>0?t.wz-l:t.wz+l,t.vx===0&&t.vy===0&&t.wx===0&&t.wy===0&&t.wz===0&&(t.mv=!1)}static touch(t,e,i,s,r,o){let a=t*i+e*s;if(a>=-1e-10)return-1;let l=i*i+s*s,c=t*t+e*e-r;if(c<=0)return 0;let h=a*a-l*c;if(h<0)return-1;let f=c/(-a+Math.sqrt(h));return f<=o?f:-1}next(t){let e=t,i=null,s=this.b;for(let r=0;r<16;r++){let o=s[r];if(!o.on)continue;let a=o.vx!==0||o.vy!==0;for(let l=r+1;l<16;l++){let c=s[l];if(!c.on||!a&&c.vx===0&&c.vy===0)continue;let h=c.x-o.x,f=c.y-o.y,u=c.vx-o.vx,d=c.vy-o.vy,_=n.touch(h,f,u,d,ec,e);_>=0&&(_<e||!i)&&(e=_,i={k:"b",p:o,q:c})}if(a){for(let l=0;l<6;l++){let c=Mn[l],h=o.x-c.x,f=o.y-c.y,u=n.touch(h,f,o.vx,o.vy,c.r*c.r,e);u>=0&&(u<e||!i)&&(e=u,i={k:"p",p:o,h:l})}if(o.x<1.27-sn&&o.x>sn-1.27&&o.y<.635-sn&&o.y>sn-.635){let l=o.x+o.vx*e,c=o.y+o.vy*e;if(l<1.27-sn&&l>sn-1.27&&c<.635-sn&&c>sn-.635)continue}for(let l of rc){let c=o.vx*l.nx+o.vy*l.ny;if(c>=0)continue;let h=o.x-l.ax,f=o.y-l.ay,u=h*l.nx+f*l.ny;if(u<-.028575)continue;let d=(u-.028575)/-c;if(d<0&&(d=0),d>e)continue;let _=(h+o.vx*d)*l.tx+(f+o.vy*d)*l.ty;_<0||_>l.l||(d<e||!i)&&(e=d,i={k:"c",p:o,nx:l.nx,ny:l.ny})}for(let l of Oo){let c=o.x-l[0],h=o.y-l[1],f=n.touch(c,h,o.vx,o.vy,jl,e);f>=0&&(f<e||!i)&&(e=f,i={k:"c",p:o,c:l})}}}return i?[e,i]:null}advance(t){for(let e of this.b)e.on&&(e.x+=e.vx*t,e.y+=e.vy*t,e.i===0&&e.x>-.635+$d&&(this.crossed||(this.crossed=this.first===null)))}solve(t){let e=t.p;if(t.k==="p"){e.on=!1,e.mv=!1,this.pots.push({b:e.i,p:t.h}),this.note("pot",{b:e.i,p:t.h,v:Math.sqrt(e.vx*e.vx+e.vy*e.vy),x:e.x,y:e.y,vx:e.vx,vy:e.vy}),e.vx=e.vy=e.wx=e.wy=e.wz=0;return}if(t.k==="b"){let x=t.q;if((e.i===0||x.i===0)&&this.first===null&&(this.first=e.i===0?x.i:e.i,this.firstOk=this.crossed),this.sh<24&&this.shock(e,x))return;let w=x.x-e.x,M=x.y-e.y,C=Math.sqrt(w*w+M*M);w/=C,M/=C;let T=(x.vx-e.vx)*w+(x.vy-e.vy)*M;if(T>=0)return;let p=T>-.004?0:Rs.ball,v=-(1+p)*T/2;e.vx-=v*w,e.vy-=v*M,x.vx+=v*w,x.vy+=v*M,e.mv=x.mv=!0,this.hits++,T<-.01&&this.note("hit",{v:-T,x:e.x,y:e.y,a:e.i,b:x.i});return}let{nx:i,ny:s}=t;if(t.c){i=e.x-t.c[0],s=e.y-t.c[1];let x=Math.sqrt(i*i+s*s);i/=x,s/=x}let r=e.vx*i+e.vy*s;if(r>=0)return;let o=r>-.01?0:Rs.rail,a=-(1+o)*r,l=-s,c=i,h=.5*(e.vx*e.vx+e.vy*e.vy)+.2*jl*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);e.vx+=a*i,e.vy+=a*s;let f=e.vx*l+e.vy*c-.028575*e.wz,u=-2/7*f,d=Rs.grip*a;u>d?u=d:u<-d&&(u=-d),e.vx+=u*l,e.vy+=u*c,e.wz-=2.5*u/.028575;let _=e.vx*i+e.vy*s,S=e.wx*i+e.wy*s,m=Rs.keep*_/.028575;e.wx=S*i+m*-s,e.wy=S*s+m*i;let g=.5*(e.vx*e.vx+e.vy*e.vy)+.2*jl*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);if(g>h){let x=Math.sqrt(h/g);e.vx*=x,e.vy*=x,e.wx*=x,e.wy*=x,e.wz*=x}e.i&&(this.railed|=1<<e.i),this.first!==null&&(this.rail=!0),r<-.02&&this.note("rail",{v:-r,x:e.x,y:e.y,b:e.i})}shock(t,e){let i=[t,e],s=(sn+Kd)*(sn+Kd),r=[];for(let x=0;x<i.length;x++)for(let w of this.b)if(w.on&&!i.includes(w)){let M=w.x-i[x].x,C=w.y-i[x].y;M*M+C*C<s&&i.push(w)}if(i.length<3)return!1;this.sh++,i.sort((x,w)=>x.i-w.i);let o=i.length,a=i.map(x=>x.x),l=i.map(x=>x.y),c=i.map(x=>x.vx),h=i.map(x=>x.vy),f=Array(o).fill(0),u=Array(o).fill(0),d=0;for(let x=0;x<o;x++){d+=c[x]*c[x]+h[x]*h[x];for(let w=x+1;w<o;w++){let M=a[w]-a[x],C=l[w]-l[x];M*M+C*C<(sn+.02)*(sn+.02)&&r.push([x,w,0])}}let _=qy*Math.sqrt(Jd/2*Zd),S=0;for(let x=0;x<4e3&&S<60;x++){let w=!1;for(let M=0;M<o;M++)f[M]=u[M]=0;for(let M of r){let[C,T]=M,p=a[T]-a[C],v=l[T]-l[C],A=p*p+v*v;if(A>=ec)continue;let E=Math.sqrt(A),R=sn-E,O=p/E,H=v/E,N=(c[T]-c[C])*O+(h[T]-h[C])*H,D=Math.sqrt(R),U=Zd*R*D-_*Math.sqrt(D)*N;U<0&&(U=0),(U>0||N<0)&&(w=!0),N<-M[2]&&(M[2]=-N),U/=Jd,f[C]-=U*O,u[C]-=U*H,f[T]+=U*O,u[T]+=U*H}for(let M=0;M<o;M++)c[M]+=f[M]*tc,h[M]+=u[M]*tc,a[M]+=c[M]*tc,l[M]+=h[M]*tc;S=w?0:S+1}let m=0;for(let x=0;x<o;x++)m+=c[x]*c[x]+h[x]*h[x];let g=m>d?Math.sqrt(d/m):1;i.forEach((x,w)=>{let M=c[w]*g-x.vx,C=h[w]*g-x.vy;M*M+C*C>1e-12&&(x.vx=c[w]*g,x.vy=h[w]*g,x.mv=!0)});for(let[x,w,M]of r)if(M>.01){this.hits++;let C=i[x],T=i[w];this.note("hit",{v:M,x:C.x,y:C.y,a:C.i,b:T.i})}return!0}step(){for(let i of this.b)i.on&&i.mv&&this.friction(i,Cs);let t=Cs,e=0;for(this.sh=0;t>0;){let i=this.next(t);if(!i){this.advance(t),this.t+=t;break}if(this.advance(i[0]),this.t+=i[0],t-=i[0],this.solve(i[1]),++e>600){this.over=!0;for(let s of this.b)s.on&&(s.vx*=.5,s.vy*=.5);if(e>900)break}}this.relax(),this.steps++,this.t=this.steps*Cs}relax(){let t=this.b;for(let e=0;e<16;e++)for(let i=e+1;i<16;i++){let s=t[e],r=t[i];if(!s.on||!r.on||!s.mv&&!r.mv)continue;let o=r.x-s.x,a=r.y-s.y,l=o*o+a*a;if(l<ec&&l>0){let c=Math.sqrt(l),h=(sn-c)/c*.5+1e-12;s.mv&&(s.x-=o*h,s.y-=a*h),r.mv&&(r.x+=o*h,r.y+=a*h)}}}run(t=12e3){for(;this.moving&&this.steps<t;)this.step();return this.result()}places(){return this.b.map(t=>t.on?[t.x,t.y]:null)}result(){let t=0;for(let e=1;e<16;e++)this.railed&1<<e&&t++;return{b:this.places(),first:this.first,ok:this.firstOk!==!1,rail:this.rail,railed:t,pots:this.pots.map(e=>[e.b,e.p]),off:[],steps:this.steps}}},rp=(n,t)=>new is(n,t).run();function Ps(n,t,e,i=0){for(let s=0;s<16;s++)if(s!==i&&n[s]){let r=n[s][0]-t,o=n[s][1]-e;if(r*r+o*o<ec+1e-7)return!1}return!0}function hu(n,t,e){return n>=-1.27+.028675&&n<=(e?-.635:1.27-.028675)&&t>=-.635+.028675&&t<=.635-.028675}function Bo(n,t,e,i,s=0){let o=-1.241275,a=i?-.635:1.27-.028725,l=.635-.028725,c=_=>_<o?o:_>a?a:_,h=_=>_<-l?-l:_>l?l:_;if(t=c(t),e=h(e),Ps(n,t,e,s))return[t,e];let f=null,u=1e9,d=sn+2e-4;for(let _=1;_<60&&!f;_++)for(let S=0;S<24;S++){let m=S/6|0,g=S%6/3-1,x=_*.006,w=c(t+x*(m===0?1:m===1?-g:m===2?-1:g)),M=h(e+x*(m===0?g:m===1?1:m===2?-g:-1)),C=(w-t)*(w-t)+(M-e)*(M-e);C<u&&Ps(n,w,M,s)&&(u=C,f=[w,M])}return f??[t,e]}function op(n,t){for(let e=0;e<400;e++){let i=.635+e*.002;if(i>1.27-.028575-1e-4)break;if(Ps(n,i,0,t))return[i,0]}for(let e=1;e<600;e++){let i=.635-e*.002;if(Ps(n,i,0,t))return[i,0]}return[.635,0]}var jy=["#f6f1e4","#f4c021","#1d4fb8","#d0281f","#5a2a8c","#ee7416","#0f7a45","#7d1a24","#15161a"],lc=n=>jy[n>8?n-8:n],uu=.145,oc=.045,yr=.046,ap=.0363,$e=1.27+uu,Ze=.635+uu,Ce=(n,t,e=0)=>new W(n,e,-t),cc=(n,t)=>{let e=document.createElement("canvas");return e.width=n,e.height=t,[e,e.getContext("2d")]};function ac(n,t=0,e=0){let i=new or(n);return i.colorSpace=xn,i.anisotropy=8,t&&(i.wrapS=i.wrapT=tr,i.repeat.set(t,e)),i}function cp(n){return()=>(n=n*16807%2147483647)/2147483647}function tv(){let[t,e]=cc(256,256),i=cp(5);e.fillStyle="#1c7f52",e.fillRect(0,0,256,256);for(let s=0;s<9e3;s++)e.fillStyle=i()>.5?`rgba(255,255,255,${i()*.05})`:`rgba(0,30,14,${i()*.09})`,e.fillRect(i()*256,i()*256,1+i()*1.6,1);return t}function ev(){let[e,i]=cc(1024,128),s=cp(19);i.fillStyle="#6b3d1f",i.fillRect(0,0,1024,128);for(let r=0;r<260;r++){let o=s()*128,a=s()*.22;i.strokeStyle=s()>.45?`rgba(38,17,6,${a})`:`rgba(190,120,62,${a*.7})`,i.lineWidth=.6+s()*2.2,i.beginPath();for(let l=0;l<=1024;l+=64){let c=o+Math.sin(l/1024*Math.PI*2+r)*2.5;l?i.lineTo(l,c):i.moveTo(l,c)}i.stroke()}return e}function lp(n,t){let e=t/2,[i,s]=cc(t,e);if(s.fillStyle=n>8?"#f6f1e4":lc(n),s.fillRect(0,0,t,e),n>8&&(s.fillStyle=lc(n),s.fillRect(0,e*.2,t,e*.6)),n)for(let r of[.25,.75]){s.save(),s.translate(r*t,e/2),s.fillStyle="#f8f4ea",s.beginPath(),s.arc(0,0,e*.185,0,7),s.fill(),s.fillStyle="#15161a",s.font=`600 ${e*(n>9?.215:.26)}px Plex, system-ui, sans-serif`,s.textAlign="center",s.textBaseline="alphabetic";let o=s.measureText(String(n));s.fillText(String(n),0,(o.actualBoundingBoxAscent-o.actualBoundingBoxDescent)/2),(n===6||n===9)&&s.fillRect(-e*.06,e*.115,e*.12,e*.018),s.restore()}else{s.fillStyle="#c8452f";for(let[r,o]of[[.25,.5],[.75,.5],[0,.5],[1,.5],[.5,.5]])s.beginPath(),s.arc(r*t,o*e,e*.028,0,7),s.fill()}return i}function nv(){let n=1.27+oc,t=.635+oc,e=[.0645,.0625],i={},s=new Ji,r=.07;s.moveTo(-$e+r,-Ze),s.lineTo($e-r,-Ze),s.quadraticCurveTo($e,-Ze,$e,-Ze+r),s.lineTo($e,Ze-r),s.quadraticCurveTo($e,Ze,$e-r,Ze),s.lineTo(-$e+r,Ze),s.quadraticCurveTo(-$e,Ze,-$e,Ze-r),s.lineTo(-$e,-Ze+r),s.quadraticCurveTo(-$e,-Ze,-$e+r,-Ze);let o=new Zi,a=Mn,l=(D,U,I,k)=>Math.atan2(k-D.y,I-D.x),c=(D,U,I,k)=>Math.sqrt(U*U-(I-(k?D.x:D.y))**2),h=(D,U,I,k,V,K)=>{o.lineTo(I,k),o.absarc(D.x,D.y,U,l(D,U,I,k),l(D,U,V,K),!1)},[f,u,d,_,S,m]=a,g=c(d,e[0],t),x=c(u,e[1],t),w=c(d,e[0],n,1);o.moveTo(S.x+x,-t),h(m,e[0],m.x-g,-t,n,m.y+w),h(d,e[0],n,d.y-w,d.x-g,t),h(u,e[1],x,t,-x,t),h(f,e[0],f.x+g,t,-n,f.y-w),h(_,e[0],-n,_.y+w,_.x+g,-t),h(S,e[1],-x,-t,x,-t),s.holes.push(o),i.frame=new oo(s,{depth:yr+.05-.006,bevelEnabled:!0,bevelSize:.006,bevelThickness:.006,bevelSegments:3,curveSegments:20}).rotateX(-Math.PI/2).translate(0,-.05,0);{let D=i.frame.attributes.position,U=i.frame.attributes.uv;for(let I=0;I<D.count;I++){let k=D.getX(I),V=D.getZ(I);Math.abs(V)>t&&Math.abs(k)<n+(Math.abs(V)-t)?U.setXY(I,k/1.1,(V+D.getY(I))*5):U.setXY(I,V/1.1+.37,(k+D.getY(I))*5)}}let M=new Ji,C=$e-.012,T=Ze-.012;M.moveTo(-C,-T),M.lineTo(C,-T),M.lineTo(C,T),M.lineTo(-C,T),M.closePath(),a.forEach((D,U)=>{let I=new Zi;I.absarc(D.x,D.y,(U%3===1?e[1]:e[0])-.002,0,Math.PI*2,!0),M.holes.push(I)}),i.bed=new lo(M,28).rotateX(-Math.PI/2);{let D=i.bed.attributes.position,U=i.bed.attributes.uv;for(let I=0;I<D.count;I++)U.setXY(I,D.getX(I)*3,D.getZ(I)*3)}let p=[],v=(...D)=>{let U=D.length===4?[0,1,2,0,2,3]:[0,1,2];for(let I of U)p.push(D[I].x,D[I].y,D[I].z)},A=oc*.788/.6157,E=oc*.2419/.9703,R=.1159/Math.SQRT2,O=.1286/2,H=yr-.002,N=(D,U,I,k)=>{let V=Ce(...D,ap),K=Ce(...U,ap),at=Ce(...D,0),_t=Ce(...U,0),Nt=Ce(...I,H),j=Ce(...k,H),wt=Ce(...I,0),It=Ce(...k,0);v(V,K,j,Nt),v(at,_t,K,V),v(_t,It,j,K),v(wt,at,V,Nt)};for(let D of[1,-1])for(let U of[1,-1]){let I=[U*O,D*.635],k=[U*(1.27-R),D*.635],V=[U*(O-E),D*t],K=[U*(1.27-R+A),D*t];U*D>0?N(I,k,V,K):N(k,I,K,V)}for(let D of[1,-1]){let U=.635-R,I=[D*1.27,U],k=[D*1.27,-U],V=[D*n,U+A],K=[D*n,-U-A];D>0?N(I,k,V,K):N(k,I,K,V)}return i.cush=new an,i.cush.setAttribute("position",new Te(p,3)),i.cush.setAttribute("uv",new Te(p.flatMap((D,U)=>U%3===0?[D*3]:U%3===2?[D*3]:[]),2)),i.cush.computeVertexNormals(),i}function ko(n,t,e,i,s,r=0,o=4){let a=o,l=null,c=null;for(let d=0;d<16;d++)if(d!==r&&n[d]){let _=is.touch(t-n[d][0],e-n[d][1],i,s,4*.028575*.028575,a);_>=0&&_<a&&(a=_,l=d)}for(let d of rc){let _=i*d.nx+s*d.ny;if(_>=0)continue;let S=t-d.ax,m=e-d.ay,g=S*d.nx+m*d.ny;if(g<0)continue;let x=Math.max(0,(g-.028575)/-_);if(x>=a)continue;let w=(S+i*x)*d.tx+(m+s*x)*d.ty;w<0||w>d.l||(a=x,l=null)}for(let d of Oo){let _=is.touch(t-d[0],e-d[1],i,s,.028575*.028575,a);_>=0&&_<a&&(a=_,l=null)}let h=null;for(let d=0;d<6;d++){let _=Mn[d],S=is.touch(t-_.x,e-_.y,i,s,_.r*_.r,a);S>=0&&S<a&&(a=S,l=null,h=d)}let f=t+i*a,u=e+s*a;return l!==null&&(c=[(n[l][0]-f)/(2*.028575),(n[l][1]-u)/(2*.028575)]),{x:f,y:u,t:a,hit:l,n:c,pocket:h}}function hp(n,{onAim:t,onAimEnd:e,onPlace:i,onPlaceEnd:s,onTap:r,onView:o,onEvent:a,onLite:l,light:c=!1,auto:h=!0}={}){let f=new Zl({canvas:n,antialias:!0,powerPreference:"high-performance"});f.toneMapping=So,f.toneMappingExposure=.98,f.shadowMap.enabled=!c,f.shadowMap.autoUpdate=!1;let u=Math.min(window.devicePixelRatio||1,c?1.5:2),d=new ys;d.background=new ce("#1d2a27");let _=new gr(f);d.environment=_.fromScene(new Ql,.04).texture,d.environmentIntensity=.55,_.dispose();let S=new mn(24,1,.05,30),m=new yo("#ffedcb",2.35);m.position.set(-1.2,3.4,1.5),m.castShadow=!0,m.shadow.mapSize.setScalar(2048),Object.assign(m.shadow.camera,{left:-1.7,right:1.7,top:1.2,bottom:-1.2,near:.5,far:6}),m.shadow.bias=-4e-4,m.shadow.normalBias=.002,m.shadow.radius=3,d.add(m,m.target);let g=nv(),x=ac(tv(),1,1),w=G=>new ui({roughness:.95,metalness:0,...G}),M=(G,nt,tt=3)=>{let ut=new Ae(G,nt);return ut.receiveShadow=!!(tt&1),ut.castShadow=!!(tt&2),d.add(ut),ut};M(g.bed,w({map:x,color:"#d6dcd6"}),1),M(g.cush,w({map:x,color:"#c4d6c8",side:In})),M(g.frame,w({map:ac(ev(),1,1),roughness:.42}));let C=new Yi({color:"#070808"}),T=new ui({color:"#1a1512",roughness:.9,side:In});Mn.forEach((G,nt)=>{let tt=nt%3===1?.0625:.0645;M(new Qr(tt,tt,.16,28,1,!0),T,0).position.copy(Ce(G.x,G.y,-.08)),M(new Ms(tt,28).rotateX(-Math.PI/2),C,0).position.copy(Ce(G.x,G.y,-.085))});{let G=new Ms(.0078,18).rotateX(-Math.PI/2),nt=[];for(let Lt of[1,-1]){for(let Ct of[1,2,3,5,6,7])nt.push([-1.27+Ct*.3175,Lt*(.635+.0937)]);for(let Ct of[1,2,3])nt.push([Lt*(1.27+.0937),-.635+Ct*.3175])}let tt=new vs(G,w({color:"#f1e6c8",roughness:.4}),nt.length),ut=new Je;nt.forEach((Lt,Ct)=>{ut.position.copy(Ce(Lt[0],Lt[1],yr+5e-4)),ut.updateMatrix(),tt.setMatrixAt(Ct,ut.matrix)}),d.add(tt)}let p=(G,nt)=>new Yi({color:G,transparent:!0,opacity:nt,depthWrite:!1,toneMapped:!1}),v=new Ki(1,1).rotateX(-Math.PI/2),A=new Ae(v,p("#dff3e4",.28));A.scale.set(.0035,1,2*.635),A.position.copy(Ce(-.635,0,6e-4));let E=new Ae(new Ms(.006,16).rotateX(-Math.PI/2),p("#dff3e4",.5));E.position.copy(Ce(.635,0,6e-4)),d.add(A,E);let R=new Ae(v,p("#ffd772",.1));R.scale.set(1.27+-.635,1,2*.635),R.position.copy(Ce((-.635-1.27)/2,0,5e-4)),R.visible=!1,d.add(R);let O=M(new Ki(14,14).rotateX(-Math.PI/2),w({color:"#20302b",roughness:1}),0);O.position.y=-.62;let H=new $n(.16,.56,.16),N=w({color:"#4d2a14",roughness:.5});for(let G of[-1,1])for(let nt of[-.5,.5])M(H,N).position.copy(Ce(G,nt,-.33));let D=M(new $n(2*$e-.06,.12,2*Ze-.06),N,2);D.position.y=-.19;let U=new co(.028575,c?24:36,c?16:24),I=(()=>{let[G,nt]=cc(64,64),tt=nt.createRadialGradient(32,32,4,32,32,31);return tt.addColorStop(0,"rgba(0,14,6,.62)"),tt.addColorStop(.55,"rgba(0,14,6,.34)"),tt.addColorStop(1,"rgba(0,14,6,0)"),nt.fillStyle=tt,nt.fillRect(0,0,64,64),new or(G)})(),k=[...Array(16)].map((G,nt)=>{let tt=new Ae(U,new ho({map:ac(lp(nt,512)),roughness:.13,metalness:0,clearcoat:c?0:.6,clearcoatRoughness:.08}));tt.castShadow=!0,tt.receiveShadow=!1,tt.visible=!1;let ut=new Ae(v,new Yi({map:I,transparent:!0,depthWrite:!1,toneMapped:!1,opacity:c?1:.55}));return ut.scale.setScalar(.028575*2.9),ut.renderOrder=1,d.add(tt,ut),tt.userData={i:nt,s:ut,drop:null},tt}),V=new bn,K=()=>{let G=y.port||y.scenic?-Math.PI/2:0;return V.setFromEuler(new kn(-Math.PI/2,0,0)).premultiply(new bn().setFromAxisAngle(new W(0,1,0),G))};function at(G,nt,tt,ut=.028575){let Lt=k[G],Ct=Lt.userData;Lt.position.copy(Ce(nt,tt,ut)),Lt.visible=!0,Ct.x=nt,Ct.y=tt,Ct.s.visible=ut>.028575*.6&&ut<.028575*3,Ct.s.position.copy(Ce(nt+(c?.002:.006),tt-(c?.002:.006),.0012+G*1e-5))}let _t=G=>{k[G].visible=k[G].userData.s.visible=!1,k[G].userData.drop=null};function Nt(G,nt){z&&Ne(),G.forEach((tt,ut)=>{if(tt){let Lt=k[ut].visible;at(ut,tt[0],tt[1]),(!Lt||nt)&&k[ut].quaternion.copy(K())}else _t(ut)}),f.shadowMap.needsUpdate=!0,Ue()}let j=new wi;{let G=[[0,0],[.0062,0],[.0065,.006],[.0065,.03],[.0105,.8],[.0145,1.42],[.0135,1.45],[0,1.45]].map(tt=>new xt(...tt)),nt=(tt,ut,Lt,Ct)=>{let kt=[];for(let ve=0;ve<=6;ve++){let pe=tt+(ut-tt)*ve/6,b=.0065;for(let B=1;B<G.length;B++)pe>=G[B-1].y&&pe<=G[B].y&&G[B].y>G[B-1].y&&(b=G[B-1].x+(G[B].x-G[B-1].x)*(pe-G[B-1].y)/(G[B].y-G[B-1].y));kt.push(new xt(Math.max(b,.006),pe))}let me=new Ae(new ao(kt,18),w({color:Lt,roughness:Ct}));me.castShadow=!0,j.add(me)};nt(0,.012,"#3d6fb0",.9),nt(.012,.035,"#f4efe2",.4),nt(.035,.82,"#dcb479",.35),nt(.82,.86,"#f4efe2",.3),nt(.86,1.42,"#5a1f16",.3),nt(1.42,1.45,"#17181a",.6),j.rotation.order="YXZ",j.visible=!1,d.add(j)}let wt=(G,nt,tt)=>{let ut=new Ae(v,p(G,nt));return ut.userData.w=tt,ut.visible=!1,ut.renderOrder=2,d.add(ut),ut},It=wt("#ffffff",.92,.0042),Vt=wt("#ffd772",.95,.0046),Et=wt("#ffffff",.6,.0034),Ot=new Ae(new Ci(.028575*.86,.028575,40).rotateX(-Math.PI/2),p("#ffffff",.95));Ot.visible=!1,Ot.renderOrder=2;let xe=new Ae(new Ci(.028575*1.5,.028575*1.85,48).rotateX(-Math.PI/2),p("#ffd772",.95));xe.visible=!1,xe.renderOrder=2,d.add(Ot,xe);let $t=new Ae(new Ci(.066,.082,48).rotateX(-Math.PI/2),p("#ffd772",1)),te=new Ae(new Ci(.028575*1.12,.028575*1.42,40).rotateX(-Math.PI/2),p("#ffd772",1)),ue=Mn.map(G=>{let nt=new Ae(new Ci(.066,.073,40).rotateX(-Math.PI/2),p("#ffd772",.4));return nt.position.copy(Ce(G.x,G.y,yr+.004)),nt.visible=!1,d.add(nt),nt});for(let G of[$t,te])G.visible=!1,G.renderOrder=4,d.add(G);te.material.depthTest=!1,$t.material.depthTest=!1;let lt=(G,nt,tt,ut,Lt)=>{let Ct=Math.hypot(ut-nt,Lt-tt);if(G.visible=Ct>.004,!G.visible)return;let kt=Math.min(2.4,Math.max(.8,1.15/Y*1e3/4));G.scale.set(Ct,1,G.userData.w*kt),G.position.copy(Ce((nt+ut)/2,(tt+Lt)/2,.0022)),G.rotation.y=Math.atan2(Lt-tt,ut-nt)},ht=null,ft=[1,0],Pt=0;function yt(){let G=!ht||!!z||!k[0].visible;j.visible=!G;for(let b of[It,Vt,Et,Ot])b.visible=!1;if(G)return;let nt=k[0].userData,[tt,ut]=ft,Lt=k.map(b=>b.visible?[b.userData.x,b.userData.y]:null),Ct=.075,kt=.028575+.012+Pt*.34,me=-ut*(ht.a??0)*.028575*-1,ve=tt*(ht.a??0)*.028575*-1;if(j.position.copy(Ce(nt.x-tt*kt+me,nt.y-ut*kt+ve,.028575+(ht.b??0)*.028575*.9+kt*Ct*.4)),j.rotation.set(-Math.PI/2+Ct,0,0),j.rotation.y=Math.atan2(-tt,ut),j.rotation.x=Math.PI/2-Ct,ht.guide==="none")return lt(It,nt.x+tt*.028575*1.4,nt.y+ut*.028575*1.4,nt.x+tt*.16,nt.y+ut*.16);let pe=ko(Lt,nt.x,nt.y,tt,ut);if(lt(It,nt.x+tt*.028575,nt.y+ut*.028575,pe.x-tt*(pe.hit===null?0:.028575),pe.y-ut*(pe.hit===null?0:.028575)),Ot.visible=!0,Ot.position.copy(Ce(pe.x,pe.y,.0024)),pe.hit!==null){let[b,B]=pe.n,Z=Lt[pe.hit],q=tt*b+ut*B,$=.1+.05*q;ht.guide==="long"&&(Lt[0]=null,$=Math.min($>9?0:3,ko(Lt,Z[0],Z[1],b,B,pe.hit,3).t)*(q<.12?.3:1)),lt(Vt,Z[0]+b*.028575,Z[1]+B*.028575,Z[0]+b*Math.max($,.028575),Z[1]+B*Math.max($,.028575));let Tt=tt-q*b,Ft=ut-q*B,Rt=ht.guide==="long"?.26:.1;lt(Et,pe.x+Tt*.028575*1.05,pe.y+Ft*.028575*1.05,pe.x+Tt*Rt,pe.y+Ft*Rt)}}function ee(G,nt){ht=G,G&&nt&&(ft=[G.x,G.y],Pt=G.p??0),yt(),c||(f.shadowMap.needsUpdate=!0),Ue()}function Bt(G){if(!ht)return!1;let nt=1-Math.exp(-G/90),tt=!1;if(ht.at&&k[0].visible){let ut=k[0].userData,Lt=ht.at[0]-ut.x,Ct=ht.at[1]-ut.y;Math.abs(Lt)+Math.abs(Ct)>5e-4?(at(0,ut.x+Lt*nt,ut.y+Ct*nt),tt=!0,c||(f.shadowMap.needsUpdate=!0)):(Lt||Ct)&&(at(0,ht.at[0],ht.at[1]),tt=!0)}return fe(nt)||tt}function fe(G){let nt=[ht.x-ft[0],ht.y-ft[1]],tt=(ht.p??0)-Pt;if(Math.abs(nt[0])+Math.abs(nt[1])<1e-4&&Math.abs(tt)<.002)return ft=[ht.x,ht.y],Pt=ht.p??0,!1;let ut=ft[0]+nt[0]*G,Lt=ft[1]+nt[1]*G,Ct=Math.hypot(ut,Lt)||1;return ft=Ct<.02?[ht.x,ht.y]:[ut/Ct,Lt/Ct],Pt+=tt*G,!0}let Zt={pockets:!1,b:null,p:null,hand:!1,kitchen:!1};function ye(G){Zt={...Zt,...G},$t.visible=Zt.p!==null,Zt.p!==null&&$t.position.copy(Ce(Mn[Zt.p].x,Mn[Zt.p].y,yr+.006)),te.visible=Zt.b!==null&&k[Zt.b]?.visible,te.visible&&te.position.copy(Ce(k[Zt.b].userData.x,k[Zt.b].userData.y,.06)),ue.forEach((nt,tt)=>nt.visible=Zt.pockets&&tt!==Zt.p),R.visible=Zt.kitchen&&Zt.hand,xe.visible=Zt.hand&&k[0].visible,xe.visible&&xe.position.copy(Ce(k[0].userData.x,k[0].userData.y,.0023)),Ue()}let z=null,se=null,de=new bn,we=new W;function At(G,{onDone:nt}={}){Ne(),Nt(G.from.map(ut=>ut&&[...ut])),ht??(ht={x:G.x,y:G.y,p:Math.min(1,G.v/8),guide:"none"}),ft=[G.x,G.y];let tt=Math.max(Pt,.12);se={sh:G,onDone:nt,t0:performance.now()+110,ev:0,pre:tt,hit:!1},ye({hand:!1,pockets:!1}),Ue()}function Ne(){z=null,se=null,ht=null,k.forEach((G,nt)=>{G.userData.drop&&_t(nt)})}function Wt(G,nt){let tt=(G-se.t0)/1e3;if(tt<0){Pt=se.pre*Math.max(0,1+tt/.11)**0*Math.max(0,-tt/.11),yt();return}se.hit||(se.hit=!0,z=new is(se.sh.from,se.sh),Pt=0,a?.({k:"cue",v:se.sh.v}),yt());let ut=Math.floor(tt/Cs),Lt=performance.now()+24;for(;z.moving&&z.steps<ut&&(z.step(),!(performance.now()>Lt&&ut-z.steps<400)););let Ct=Math.max(0,Math.min(1,tt/Cs-z.steps))*Cs;for(;se.ev<z.ev.length;se.ev++){let kt=z.ev[se.ev];a?.(kt),kt.k==="pot"&&(k[kt.b].userData.drop={t:G,x:kt.x,y:kt.y,vx:kt.vx,vy:kt.vy,p:kt.p})}for(let kt of z.b)kt.on&&(at(kt.i,kt.x+kt.vx*Ct,kt.y+kt.vy*Ct),Jt(kt.i,kt.wx,kt.wy,kt.wz,nt));if(!z.moving&&!k.some(kt=>kt.userData.drop)){let kt=se.onDone;se=null,z=null,ht=null,kt?.()}}function Jt(G,nt,tt,ut,Lt){let Ct=Math.sqrt(nt*nt+tt*tt+ut*ut);Ct<.001||(we.set(nt/Ct,ut/Ct,-tt/Ct),k[G].quaternion.premultiply(de.setFromAxisAngle(we,Ct*Lt/1e3)).normalize())}function L(G,nt){let tt=!1;return k.forEach((ut,Lt)=>{let Ct=ut.userData.drop;if(!Ct)return;let kt=(G-Ct.t)/1e3;if(kt>.34)return _t(Lt);tt=!0;let me=Mn[Ct.p],ve=Ct.x+Ct.vx*kt,pe=Ct.y+Ct.vy*kt,b=ve-me.x,B=pe-me.y,Z=Math.hypot(b,B),q=.064-.028575;Z>q&&kt>.02&&(ve=me.x+b/Z*q,pe=me.y+B/Z*q),at(Lt,ve,pe,.028575-4.9*kt*kt*.5-kt*.05),ut.userData.s.visible=!1,Jt(Lt,-Ct.vy/.028575*.6,Ct.vx/.028575*.6,0,nt)}),tt}let y={scenic:!1,port:!0,top:!0,zoom:1,px:0,py:0,el:.42,inset:{t:60,b:130,l:8,r:8}},Y=300,dt=1,rt=1,St=1,ct=null,it=()=>y.scenic?!1:y.top?y.zoom!==1:Math.abs(y.el-.42)>.02||y.zoom!==1;function st(G=1){dt=n.clientWidth||1,rt=n.clientHeight||1;let nt=y.inset,tt=Math.max(60,dt-nt.l-nt.r),ut=Math.max(60,rt-nt.t-nt.b),Lt=nt.l+tt/2,Ct=nt.t+ut/2;y.port=ut>tt,S.aspect=dt/rt;let kt=Math.tan((S.fov=y.top?20:34)*Math.PI/360),me=new W,ve=new W,pe=new W,b=y.port?[2*Ze,2*$e]:[2*$e,2*Ze];if(Y=Math.min(tt/b[0],ut/b[1])*y.zoom,y.top){let B=rt/(2*Y*kt),Z=Math.max(0,$e-(y.port?ut:tt)/2/Y),q=Math.max(0,Ze-(y.port?tt:ut)/2/Y);y.px=Math.max(-Z,Math.min(Z,y.px)),y.py=Math.max(-q,Math.min(q,y.py)),pe.copy(Ce(y.px,y.py,yr)),me.copy(pe),me.y+=B,ve.copy(y.port?Ce(1,0):Ce(0,1))}else if(y.scenic){let B=y.port?1:.86;pe.copy(Ce(.7,0,.03)),me.copy(Ce(.7-1.02*B,-.42*B,.5*B)),ve.set(0,1,0)}else{let B=k[0].visible?k[0].userData:{x:-.635,y:0},[Z,q]=F,$=(y.port?1.5:1.15)/y.zoom,Tt=y.port?.5:.42;pe.copy(Ce(B.x+Z*Tt,B.y+q*Tt,.02)),me.copy(pe).add(Ce(-Z*($*Math.cos(y.el)+.12),-q*($*Math.cos(y.el)+.12),$*Math.sin(y.el)+.1)),ve.set(0,1,0)}ct&&G<1&&(me.lerpVectors(ct.P,me,G),pe.lerpVectors(ct.T,pe,G),ve.lerpVectors(ct.U,ve,G).normalize(),S.fov=ct.f+(S.fov-ct.f)*G),S.up.copy(ve),S.position.copy(me),S.lookAt(pe),S.userData={P:me,T:pe,U:ve,f:S.fov},S.setViewOffset(dt,rt,dt/2-Lt,rt/2-Ct,dt,rt),S.updateProjectionMatrix(),S.updateMatrixWorld()}let vt=!0,F=[1,0];function ot(){vt||(ct={...S.userData,P:S.position.clone(),U:S.up.clone(),T:S.userData.T.clone(),f:S.fov},St=performance.now(),Ue())}let et=()=>o?.({off:it(),top:y.top});function bt(G,nt=!1){y.top===G&&y.scenic===nt||(y.top=G,y.scenic=nt,y.zoom=1,y.px=y.py=0,y.el=.42,F=[...ft],ot(),et())}function gt(){y.zoom=1,y.px=y.py=0,y.el=.42,ot(),et()}function Mt(G,nt,tt){let ut=y.top&&Kt(nt,tt);if(y.zoom=Math.min(3,Math.max(1,G)),y.zoom<1.03&&(y.zoom=1),st(),ut){let Lt=Kt(nt,tt);Lt&&(y.px+=ut.x-Lt.x,y.py+=ut.y-Lt.y,st())}Ue(),et()}let Gt=new vo,ie=new An(new W(0,1,0),-.028575),pt=new xt,Xt=new W;function Kt(G,nt){let tt=n.getBoundingClientRect();return pt.set((G-tt.left)/tt.width*2-1,1-(nt-tt.top)/tt.height*2),Gt.setFromCamera(pt,S),Gt.ray.intersectPlane(ie,Xt)?{x:Xt.x,y:-Xt.z}:null}let P=(G,nt,tt=.028575)=>{let ut=Ce(G,nt,tt).project(S);return[(ut.x+1)/2*dt,(1-ut.y)/2*rt]},X=new Map,J=null,mt=null,Qt={aim:!1,hand:!1};n.addEventListener("pointerdown",G=>{if(n.setPointerCapture?.(G.pointerId),X.set(G.pointerId,[G.clientX,G.clientY]),X.size>1){J?.k==="hand"&&s?.(),J=null;let[Ct,kt]=[...X.values()];mt={d:Math.hypot(Ct[0]-kt[0],Ct[1]-kt[1]),z:y.zoom,m:[(Ct[0]+kt[0])/2,(Ct[1]+kt[1])/2]};return}let nt=Kt(G.clientX,G.clientY),tt=k[0].userData,ut=G.pointerType==="touch",Lt=Qt.aim?"aim":"pan";if(Qt.hand&&nt&&k[0].visible){let Ct=P(tt.x,tt.y);Math.hypot(Ct[0]-G.clientX,Ct[1]-G.clientY)<(ut?38:26)&&(Lt="hand")}J={k:Lt,x:G.clientX,y:G.clientY,lx:G.clientX,ly:G.clientY,f:nt,moved:!1,touch:ut,off:nt&&Lt==="hand"?[tt.x-nt.x,tt.y-nt.y]:null,el:y.el}}),n.addEventListener("pointermove",G=>{if(!X.has(G.pointerId))return;if(X.set(G.pointerId,[G.clientX,G.clientY]),mt&&X.size===2){let[tt,ut]=[...X.values()],Lt=Math.hypot(tt[0]-ut[0],tt[1]-ut[1]),Ct=[(tt[0]+ut[0])/2,(tt[1]+ut[1])/2],kt=y.top&&Kt(...mt.m),me=kt&&Kt(...Ct);if(kt&&me){let ve=kt.x-me.x,pe=kt.y-me.y;y.px+=ve,y.py+=pe}mt.m=Ct,Mt(mt.z*Lt/mt.d,...Ct);return}if(!J)return;if(!J.moved){if(Math.hypot(G.clientX-J.x,G.clientY-J.y)<(J.touch?7:3))return;J.moved=!0,J.lx=G.clientX,J.ly=G.clientY,J.f=Kt(G.clientX,G.clientY);return}if(J.k==="aim"&&!y.top){let tt=(G.clientX-J.lx)*.0042,ut=Math.cos(tt),Lt=Math.sin(-tt);t?.(ft[0]*ut-ft[1]*Lt,ft[0]*Lt+ft[1]*ut),y.el=Math.min(1.25,Math.max(.16,y.el+(G.clientY-J.ly)*.004)),J.lx=G.clientX,J.ly=G.clientY,et(),Ue();return}let nt=Kt(G.clientX,G.clientY);if(nt){if(J.k==="hand"){i?.(nt.x+J.off[0],nt.y+J.off[1]);return}if(J.k==="aim"&&J.f){let tt=k[0].userData,ut=J.f.x-tt.x,Lt=J.f.y-tt.y,Ct=nt.x-tt.x,kt=nt.y-tt.y,me=Math.max(.3*.3,Math.hypot(ut,Lt)*Math.hypot(Ct,kt)),ve=Math.max(-.6,Math.min(.6,(ut*kt-Lt*Ct)/me)),pe=Math.sqrt(1-ve*ve);J.f={...nt},t?.(ft[0]*pe-ft[1]*ve,ft[0]*ve+ft[1]*pe);return}if(J.k==="pan"&&y.top&&y.zoom>1&&J.f){let tt=Kt(J.lx,J.ly);y.px+=tt.x-nt.x,y.py+=tt.y-nt.y,J.lx=G.clientX,J.ly=G.clientY,st(),Ue()}else if(J.k==="pan"&&!y.top){let tt=(G.clientX-J.lx)*.005,ut=Math.cos(tt),Lt=Math.sin(-tt);F=[F[0]*ut-F[1]*Lt,F[0]*Lt+F[1]*ut],y.el=Math.min(1.25,Math.max(.16,y.el+(G.clientY-J.ly)*.004)),J.lx=G.clientX,J.ly=G.clientY,J.own=!0,et(),Ue()}}});let re=G=>{let nt=J;if(X.delete(G.pointerId),X.size<2&&(mt=null),J=null,!nt)return;if(nt.k==="hand"&&nt.moved)return s?.();if(nt.moved){nt.k==="aim"&&e?.();return}if(G.type!=="pointerup")return;let tt=Kt(G.clientX,G.clientY);if(!tt)return;let ut=null,Lt=.06,Ct=null,kt=Math.max(.05,20/Y);for(let me=1;me<16;me++)if(k[me].visible){let ve=Math.hypot(k[me].userData.x-tt.x,k[me].userData.y-tt.y);ve<Lt&&(Lt=ve,ut=me)}Mn.forEach((me,ve)=>{Math.hypot(me.x-tt.x,me.y-tt.y)<.075+kt*.6&&(Ct=ve)}),ut!==null&&Lt<.028575&&(Ct=null),r?.({ball:Ct===null?ut:null,pocket:Ct,x:tt.x,y:tt.y})};n.addEventListener("pointerup",re),n.addEventListener("pointercancel",re),n.addEventListener("wheel",G=>{G.preventDefault(),Mt(y.zoom*Math.exp(-G.deltaY*.0014),G.clientX,G.clientY)},{passive:!1});let Oe=!1,Xe=0,rn=16,Fn=!1;function Ue(){!Oe&&!vt&&(Oe=!0,requestAnimationFrame($o))}function $o(){Oe=!1;let G=performance.now(),nt=Math.min(200,G-Xe),tt=!1;if(se&&(Wt(G,Math.min(nt,60)),tt=!0),L(G,nt)&&(tt=!0),!se&&ht&&Bt(nt)&&(tt=!0,yt()),xe.visible){let Ct=1+Math.sin(G/240)*.07;xe.scale.set(Ct,1,Ct),tt=!0}let ut=1,Lt=!!ct;if(ct&&(ut=Math.min(1,(G-St)/650),ut=1-(1-ut)**3,ut>=1?ct=null:tt=!0),!y.top&&ht&&!se){let Ct=Math.min(1,nt/70),kt=F[0]+(ft[0]-F[0])*Ct,me=F[1]+(ft[1]-F[1])*Ct,ve=Math.hypot(kt,me)||1;Math.abs(kt/ve-ft[0])+Math.abs(me/ve-ft[1])>.001&&(tt=!0),F=[kt/ve,me/ve]}(tt||!y.top||Lt)&&st(ut),se&&!c&&(f.shadowMap.needsUpdate=!0),f.render(d,S),tt&&Fn&&(rn=rn*.88+Math.min(G-Xe,400)*.12,rn>40&&(u>1?(u=Math.max(1,u-.5),rn=16,ii()):rn>52&&!c&&h&&Tr())),Xe=G,Fn=tt,tt&&Ue()}function Tr(){if(!c){c=!0,l?.(),f.shadowMap.enabled=!1,m.castShadow=!1,d.traverse(G=>{G.material&&(G.material.needsUpdate=!0)});for(let G of k)G.material.clearcoat=0,G.userData.s.material.opacity=1;Ue()}}c&&(m.castShadow=!1);function ii(){let G=n.clientWidth,nt=n.clientHeight;if(!G||!nt)return;f.setPixelRatio(u),f.setSize(G,nt,!1);let tt=y.port;st(),tt!==y.port&&!se&&k.forEach(ut=>{ut.visible&&ut.userData.still!==!1&&ut.quaternion.copy(K())}),f.shadowMap.needsUpdate=!0,Ue()}return addEventListener("resize",ii),n.addEventListener("webglcontextrestored",()=>{f.shadowMap.needsUpdate=!0,Ue()}),document.fonts?.load?.("600 40px Plex").then(()=>{k.forEach((G,nt)=>{G.material.map.dispose(),G.material.map=ac(lp(nt,512)),G.material.needsUpdate=!0}),Ue()}),{place:Nt,setAim:ee,setMark:ye,play:At,stop:Ne,setTop:bt,resetView:gt,goLight:Tr,screenOf:P,floorAt:Kt,view:y,cam:S,gl:f,scene:d,resize:ii,get light(){return c},get dir(){return ft},get busy(){return!!se},get idle(){return!se&&!ct&&!k.some(G=>G.userData.drop)},get ppm(){return Y},moveCue(G,nt){at(0,G,nt),xe.visible&&xe.position.copy(Ce(G,nt,.0023)),yt(),c||(f.shadowMap.needsUpdate=!0),Ue()},setCan(G){Qt={...Qt,...G}},at:G=>k[G].visible?[k[G].userData.x,k[G].userData.y]:null,setInset(G){let nt=JSON.stringify(G);nt!==y.ik&&(y.ik=nt,Object.assign(y.inset,G),ii())},start(){vt=!1,ii(),f.shadowMap.needsUpdate=!0,Ue()},render(){st(),f.shadowMap.needsUpdate=!0,f.render(d,S)},rect(){let G=y.inset,nt=Math.max(60,dt-G.l-G.r),tt=Math.max(60,rt-G.t-G.b),ut=tt>nt,Lt=ut?[2*Ze,2*$e]:[2*$e,2*Ze],Ct=Math.min(nt/Lt[0],tt/Lt[1]);return{x:G.l+(nt-Lt[0]*Ct)/2,y:G.t+(tt-Lt[1]*Ct)/2,w:Lt[0]*Ct,h:Lt[1]*Ct,s:Ct,port:ut,rail:uu*Ct}},finish(){if(!se)return;let G=se.onDone;se=null,z=null,ht=null,G?.()},wake:Ue}}var vu={};Ip(vu,{FOOT:()=>Is,HEAD:()=>Dn,HL:()=>Ln,HW:()=>Hn,OPTIONS:()=>vr,R:()=>ae,SEATS:()=>dc,behind:()=>Ni,choose:()=>du,decide:()=>xu,expire:()=>yu,foe:()=>ss,foulText:()=>_c,freeSpot:()=>Ps,fresh:()=>Ho,inHand:()=>Qn,inside:()=>hu,judge:()=>up,kindOf:()=>Di,left:()=>mc,merge:()=>gu,nearest:()=>Bo,needCall:()=>gc,newRack:()=>fu,newerPerm:()=>yc,nextGame:()=>_u,onEight:()=>Ds,open:()=>zo,outcome:()=>Go,permOk:()=>pu,rack:()=>pc,settle:()=>Sc,stamp:()=>mu,strike:()=>Mc,tally:()=>vc,timeFoul:()=>fp,turnSeat:()=>rs,turnTeam:()=>pp,valid:()=>xc});var dc={1:["a1","b1"],2:["a1","b1","a2","b2"]},Di=n=>n===8?"e":n<8?"s":"t",ss=n=>n==="a"?"b":"a";function pc(n){let t=n%2147483646+1,e=u=>(t=t*48271%2147483647)%u,i=()=>(e(2001)-1e3)/1e7,s=sp(3e-4).map(([u,d])=>[u+i(),d+i()]),r=Array(16).fill(null),o=u=>{for(let d=u.length-1;d>0;d--){let _=e(d+1);[u[d],u[_]]=[u[_],u[d]]}return u},a=o([1,2,3,4,5,6,7]),l=o([9,10,11,12,13,14,15]),c=e(2),h=Array(15);h[4]=8,h[10]=c?a.pop():l.pop(),h[14]=c?l.pop():a.pop();let f=o([...a,...l]);for(let u=0;u<15;u++)h[u]??(h[u]=f.pop()),r[h[u]]=s[u];return r[0]=[...cu],r}var fu=(n,t)=>({b:pc(n),t,i:{a:0,b:0},ph:"break",grp:{a:null,b:null},pk:null,pots:[],win:null,why:null,br:t}),mc=(n,t)=>{let e=n.grp[t],i=0;if(e)for(let s=1;s<16;s++)Di(s)===e&&n.b[s]&&i++;return i},zo=n=>!n.grp.a,Ds=(n,t)=>!!n.grp[t]&&mc(n,t)===0,Qn=n=>n.ph==="break"||n.ph==="hand"||n.ph==="kitchen",Ni=n=>n.ph==="break"||n.ph==="kitchen",gc=(n,t)=>n.ph==="break"||n.ph==="pick"||n.ph==="over"?null:Ds(n,n.t)?"eight":t==="std"?"both":null,iv={scratch:"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062F\u062E\u0644\u062A \u0627\u0644\u062C\u064A\u0628",none:"\u0645\u0627 \u0644\u0645\u0633 \u0623\u064A \u0643\u0631\u0629",wrong:"\u0644\u0645\u0633 \u0623\u0648\u0644 \u0634\u064A \u0643\u0631\u0629 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",eight:"\u0644\u0645\u0633 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0634\u064A",rail:"\u0645\u0627 \u0648\u0635\u0644\u062A \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629",off:"\u0637\u0644\u0639\u062A \u0643\u0631\u0629 \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",line:"\u0636\u0631\u0628 \u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637 \u0642\u0628\u0644 \u0645\u0627 \u062A\u0639\u062F\u0651\u064A\u0647 \u0627\u0644\u0628\u064A\u0636\u0627\u0621",time:"\u0627\u0646\u062A\u0647\u0649 \u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629"},_c=n=>iv[n]??"";function up(n,t,e,i){let s=n.t,r=ss(s),o={...n,b:t.b.map(T=>T&&[...T]),i:{...n.i},grp:{...n.grp},pk:null,pots:[...n.pots]},a=t.pots.filter(T=>T[0]!==0),l=t.pots.some(T=>T[0]===0)||t.off.includes(0),c=t.off.filter(T=>T),h=a.find(T=>T[0]===8),f=c.includes(8),u=T=>(o.t=r,o.i[s]^=1,o.ph=T,o),d=()=>(o.ph="play",o),_=(T,p)=>(o.ph="over",o.win=T,o.why=p,o),S=T=>{for(let p of a)(p[0]!==8||T)&&o.pots.push(p[0])},m=null,g=null,x=(T,p={})=>({g:T,foul:m,say:g,pots:a.map(v=>v[0]),...p}),w=Ds(n,s),M=zo(n);if(t.first===null)m="none";else if(n.ph!=="break"){let T=Di(t.first);(M?T==="e":w?T!=="e":T!==n.grp[s])?m=T==="e"?"eight":"wrong":Ni(n)&&!t.ok?m="line":!t.rail&&!a.length&&(m="rail")}if(l&&(m="scratch"),c.length&&(m="off"),n.ph==="break"){if(h||f){for(let p of a)p[0]!==8&&o.pots.push(p[0]);return o.b[8]=null,o.ph="pick",o.pk={k:m?"eightFoul":"eight",by:m?r:s,from:s},m&&(o.t=r,o.i[s]^=1,o.b[0]=null),g=m?"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629 \u0645\u0639 \u062E\u0637\u0623":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629",x(o)}S();let T=a.length||t.railed>=4;return m&&T?(g="\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u0627\u0644\u064A\u062F \u0648\u0631\u0627 \u0627\u0644\u062E\u0637",x(u("kitchen"))):T?a.length?(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(d())):(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(u("play"))):(u("pick"),o.pk={k:m?"badFoul":"bad",by:r,from:s},g="\u0643\u0633\u0631\u0629 \u0646\u0627\u0642\u0635\u0629: \u0644\u0627\u0632\u0645 \u0664 \u0643\u0631\u0627\u062A \u062A\u0644\u0645\u0633 \u0627\u0644\u062D\u0627\u0641\u0629",x(o))}if(f)return S(),x(_(r,"off8"));if(h)return S(!0),w?m?x(_(r,"foul8")):i&&i.p!==h[1]?x(_(r,"pocket")):x(_(s,"win")):x(_(r,"early"));if(S(),m)return x(u("hand"));let C=e==="std"&&!w?a.filter(T=>i&&T[0]===i.b&&T[1]===i.p):a;if(M&&C.length){let T=Di(C[0][0]);return o.grp[s]=T,o.grp[r]=T==="s"?"t":"s",x(d(),{took:T})}return!w&&C.some(T=>Di(T[0])===n.grp[s])?x(d()):(a.length&&e==="std"&&!w&&!C.length&&(g="\u062F\u062E\u0644\u062A \u0643\u0631\u0629 \u063A\u064A\u0631 \u0627\u0644\u0644\u064A \u062D\u062F\u062F\u0647\u0627"),x(u("play")))}function fp(n){let t=ss(n.t),e={...n,i:{...n.i,[n.t]:n.i[n.t]^1},t,pk:null};return n.ph==="break"?{...e,ph:"break",br:t}:n.ph==="pick"?du(n,vr[n.pk.k][0][0],1):{...e,ph:Ni(n)?"kitchen":"hand"}}var vr={bad:[["go","\u0623\u0643\u0645\u0644 \u0639\u0644\u0649 \u0627\u0644\u0648\u0636\u0639"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],badFoul:[["hand","\u0622\u062E\u0630 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],eight:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0623\u0643\u0645\u0644"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631"]],eightFoul:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u064A"],["rerack","\u064A\u0639\u064A\u062F \u062E\u0635\u0645\u064A \u0627\u0644\u0643\u0633\u0631\u0629"]]};function du(n,t,e){if(n.ph!=="pick"||!vr[n.pk.k].some(a=>a[0]===t))return null;let{k:i,by:s,from:r}=n.pk;if(t==="rerack")return{...fu(e,i==="eightFoul"?r:s),i:n.i};let o={...n,b:n.b.map(a=>a&&[...a]),pk:null,t:s};return t==="spot"?(o.b[8]=null,o.b[8]=op(o.b,8),o.ph=i==="eightFoul"?"kitchen":"play"):o.ph=t==="hand"?"kitchen":"play",o}var Ho=(n={})=>{let t=n.n??1,e=n.br??"a",i=n.seed??1;return{n:t,mode:1,rule:"free",clock:0,aim:"long",h:null,seats:{a1:null,b1:null,a2:null,b2:null},on:!1,sv:0,q:0,e:null,re:{a:0,b:0},sc:[0,0],pm:{v:0,open:!1,mute:[],ok:[]},sh:null,...n,br:void 0,g:fu(i,e),seed:i}},Ls=Number.isFinite,uc=Number.isInteger,sv=n=>n===null||typeof n?.id=="string"&&n.id.length<24&&typeof n.nm=="string"&&n.nm.length<24,dp=n=>Array.isArray(n)&&n.length===16&&n.every(t=>t===null||Array.isArray(t)&&Ls(t[0])&&Ls(t[1])&&Math.abs(t[0])<1.5&&Math.abs(t[1])<.85),rv=n=>n===null||n&&dp(n.from)&&Ls(n.x)&&Ls(n.y)&&Ls(n.v)&&n.v>0&&n.v<12&&Ls(n.a)&&Ls(n.b)&&Math.abs(n.a)<=1&&Math.abs(n.b)<=1,pu=n=>!!n&&uc(n.v)&&n.v>=0&&typeof n.open=="boolean"&&[n.mute,n.ok].every(t=>Array.isArray(t)&&t.length<80&&t.every(e=>typeof e=="string"&&e.length<24));function xc(n){return!!n&&uc(n.n)&&n.n>0&&uc(n.q)&&n.q>=0&&(n.mode===1||n.mode===2)&&["free","std"].includes(n.rule)&&[0,30,60].includes(n.clock)&&["long","short","none"].includes(n.aim)&&uc(n.sv)&&n.seats&&["a1","a2","b1","b2"].every(t=>sv(n.seats[t]))&&n.g&&dp(n.g.b)&&["a","b"].includes(n.g.t)&&["break","play","hand","kitchen","pick","over"].includes(n.g.ph)&&n.g.grp&&n.g.i&&Array.isArray(n.g.pots)&&(n.g.ph!=="pick"||!!vr[n.g.pk?.k])&&rv(n.sh)&&Array.isArray(n.sc)&&n.sc.length===2&&n.re&&pu(n.pm)}var mu=n=>[n.n,n.sv,n.q,n.e?1:0,n.re.a,n.re.b,n.pm.v].join("."),fc=(n,t)=>JSON.stringify(t)<JSON.stringify(n)?t:n,yc=(n,t)=>pu(t)?t.v>n.v?t:t.v<n.v?n:fc(n,t):n,hc=n=>n.sh?1:0;function gu(n,t){if(!xc(t))return n;let e=o=>({seats:o.seats,sv:o.sv,on:o.on,mode:o.mode,rule:o.rule,clock:o.clock,aim:o.aim,h:o.h}),i={...t.sv>n.sv?e(t):t.sv<n.sv?e(n):fc(e(n),e(t)),pm:yc(n.pm,t.pm)};if(t.n!==n.n)return{...t.n>n.n?t:n,...i};let s=o=>({q:o.q,g:o.g,sh:o.sh,seed:o.seed});return{...t.q>n.q?t:t.q<n.q?n:hc(n)!==hc(t)?hc(n)>hc(t)?n:t:fc(s(n),s(t)).g===n.g?n:t,...i,e:n.e&&t.e?fc(n.e,t.e):n.e??t.e,re:{a:n.re.a|t.re.a,b:n.re.b|t.re.b}}}var pp=n=>n.g.ph==="pick"?n.g.pk.by:n.g.t,rs=n=>{let t=pp(n);return t+(n.mode===2?n.g.i[t]+1:1)};function Go(n){return n.e?{win:ss(n.e.by),why:"resign"}:n.g.ph==="over"?{win:n.g.win,why:n.g.why}:null}var vc=n=>{let t=Go(n),e=[...n.sc];return t&&e[t.win==="a"?0:1]++,e},_u=n=>Ho({n:n.n+1,mode:n.mode,rule:n.rule,clock:n.clock,aim:n.aim,h:n.h,seats:n.seats,sv:n.sv,on:n.on,sc:vc(n),pm:n.pm,seed:(n.seed*48271+11)%2147483647,br:n.n%2?"b":"a"});function Mc(n,t,e){let i=n.g;if(!t||i.ph==="pick"||i.ph==="over")return null;let s=i.b.map(a=>a&&[...a]);if(Qn(i)){let a=t.at??s[0]??[...cu];if(s[0]=null,!hu(a[0],a[1],Ni(i))||!Ps(s,a[0],a[1]))return null;s[0]=[a[0],a[1]]}if(!s[0])return null;let r=Math.sqrt(t.x*t.x+t.y*t.y);if(!(r>0)||!(t.v>0))return null;let o={from:s,x:t.x/r,y:t.y/r,v:t.v,a:t.a??0,b:t.b??0,call:t.call??null};return{sh:o,...Sc({...n,g:i},o)}}function Sc(n,t,e){let i=e??rp(t.from,t),s=up({...n.g,b:t.from},i,n.rule,t.call);return{r:i,j:s,S:{...n,q:n.q+1,g:s.g,sh:{...t,r:i,foul:s.foul,say:s.say,took:s.took??null,by:n.g.t,ph:n.g.ph}}}}var xu=(n,t,e)=>{let i=du(n.g,t,e);return i&&{...n,q:n.q+1,g:i,sh:null,seed:e}},yu=(n,t)=>n.g.ph==="over"?null:{...n,q:n.q+1,g:fp(n.g),sh:null,tf:n.q+1};var ze,mp=0,jn=()=>{try{return ze??(ze=new(window.AudioContext||window.webkitAudioContext)),ze.state==="suspended"&&ze.resume(),ze.state!=="closed"}catch{return!1}};function ti(n,t,e,i,s="sine",r=n){let o=ze.createOscillator(),a=ze.createGain();o.type=s,o.frequency.setValueAtTime(n,t),o.frequency.exponentialRampToValueAtTime(r,t+e),a.gain.setValueAtTime(i,t),a.gain.exponentialRampToValueAtTime(1e-4,t+e),o.connect(a).connect(ze.destination),o.start(t),o.stop(t+e)}var bc;function Ns(n,t,e,i,s=1){if(!bc){let l=ze.sampleRate*.4|0;bc=ze.createBuffer(1,l,ze.sampleRate);let c=bc.getChannelData(0);for(let h=0;h<l;h++)c[h]=Math.random()*2-1}let r=ze.createBufferSource(),o=ze.createBiquadFilter(),a=ze.createGain();r.buffer=bc,o.type="bandpass",o.frequency.value=i,o.Q.value=s,a.gain.setValueAtTime(e,n),a.gain.exponentialRampToValueAtTime(1e-4,n+t),r.connect(o).connect(a).connect(ze.destination),r.start(n,Math.random()*.2,t)}var wc=(n,t)=>Math.min(1,Math.sqrt(Math.max(0,n)/t)),Sn={unlock:jn,cue(n){if(!jn())return;let t=ze.currentTime,e=wc(n,8);ti(620,t,.035,.22*e+.04,"triangle",300),Ns(t,.03,.3*e+.05,1900,1.4)},hit(n){if(n<.05||!jn())return;let t=ze.currentTime;if(t-mp<.012)return;mp=t;let e=wc(n,5);ti(2650+Math.random()*180,t,.028+.02*e,.2*e+.012,"sine",2100),Ns(t,.016,.5*e+.02,4300,1.2)},rail(n){if(n<.12||!jn())return;let t=ze.currentTime,e=wc(n,5);ti(138,t,.09,.32*e,"sine",84),Ns(t,.05,.22*e,420,.8)},pot(n){if(!jn())return;let t=ze.currentTime,e=.4+.6*wc(n,4);Ns(t+.03,.06,.4*e,700,1),ti(172,t+.04,.13,.34*e,"triangle",92),Ns(t+.15,.05,.26*e,1500,2),Ns(t+.24,.05,.16*e,1250,2)},foul(){if(!jn())return;let n=ze.currentTime;ti(230,n,.2,.16,"triangle",180),ti(172,n+.17,.3,.16,"triangle",130)},turn(){if(!jn())return;let n=ze.currentTime;ti(523,n,.16,.09,"triangle",523),ti(784,n+.12,.26,.09,"triangle",784)},tick(){jn()&&Ns(ze.currentTime,.03,.22,2400,3)},join(){if(!jn())return;let n=ze.currentTime;[392,440,587].forEach((t,e)=>ti(t,n+e*.11,.42,.1,"triangle",t))},win(){if(!jn())return;let n=ze.currentTime;[523,659,784,1047].forEach((t,e)=>ti(t,n+e*.13,.5,.1,"triangle",t))},lose(){if(!jn())return;let n=ze.currentTime;[392,330,262].forEach((t,e)=>ti(t,n+e*.17,.45,.1,"triangle",t))}};var Vo={s:"\u0627\u0644\u0633\u0627\u062F\u0629",t:"\u0627\u0644\u0645\u062E\u0637\u0637\u0629"},bp={win:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0645\u062D\u062F\u062F",early:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0642\u0628\u0644 \u0645\u0627 \u064A\u062E\u0644\u0651\u0635 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",foul8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0645\u0639 \u062E\u0637\u0623",pocket:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u062C\u064A\u0628 \u063A\u064A\u0631 \u0627\u0644\u0645\u062D\u062F\u062F",off8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0637\u0644\u0639\u062A \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",resign:"\u0627\u0646\u0633\u062D\u0627\u0628"},ov=n=>n===1?"\u0628\u0627\u0642\u064A \u0643\u0631\u0629":n===2?"\u0628\u0627\u0642\u064A \u0643\u0631\u062A\u064A\u0646":`\u0628\u0627\u0642\u064A ${fn(n)} \u0643\u0631\u0627\u062A`,Ie={x:1,y:0,a:0,b:0},Un=0,ni=null,Us={b:null,p:null},as=null,Wo="",Ui=null,ei={k:"",at:0,guess:!1},Mu=!1,Su=!1,Ec="",Mr=!1,gp=0,Tc="",wp=0,os=()=>Q.S.mode===2,wr=()=>Q.S.n+":"+Q.S.q,Gn=()=>Go(Q.S),qo=()=>Q.S.on&&!Gn(),Nn=()=>Q.mySeat()?.[0]??null,bu=()=>Ui??Q.S.g,Au=()=>1+Math.floor(Math.random()*2e9);function Yo(){let n=rs(Q.S),t=n[0]+(n[1]==="1"?"2":"1");return os()&&!Q.present(n)&&Q.present(t)?t:n}var ls=()=>Q.entered&&qo()&&!he.busy&&Q.mySeat()===Yo(),We=()=>ls()&&Q.S.g.ph!=="pick",Ru=()=>ls()&&Q.S.g.ph==="pick",wu=()=>Math.max(0,Date.now()-ei.at),av=n=>`${n.rule==="std"?"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u0627\u0644\u0631\u0633\u0645\u064A":"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u062D\u0631"}\u060C ${n.clock?fn(n.clock)+" \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0636\u0631\u0628\u0629":"\u0628\u062F\u0648\u0646 \u0648\u0642\u062A"}\u060C \u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628 ${{long:"\u0637\u0648\u064A\u0644",short:"\u0642\u0635\u064A\u0631",none:"\u0645\u0642\u0641\u0648\u0644"}[n.aim]}`,he=hp(Yt("#board"),{light:(window.GAME_CFG??{}).light??(Date.now()-(tn.get("lite")??0)<6048e5||(navigator.deviceMemory??8)<=2),auto:(window.GAME_CFG??{}).light===void 0,onLite(){tn.set("lite",Date.now())},onAim(n,t){We()&&Sr(n,t)},onTap:cv,onPlace(n,t){We()&&Qn(Q.S.g)&&lv(n,t)},onPlaceEnd(){mi(!0)},onView({off:n,top:t}){Eu&&Cp(Eu),Yt("#reset").classList.toggle("show",n&&!!Q.room),si("#flip",t?"\u062E\u0644\u0641 \u0627\u0644\u0639\u0635\u0627":"\u0645\u0646 \u0641\u0648\u0642")},onEvent(n){if(n.k==="cue")return Sn.cue(n.v);if(n.k==="hit")return Sn.hit(n.v);if(n.k==="rail")return Sn.rail(n.v);n.k==="pot"&&(Sn.pot(n.v),Ui&&n.b&&n.b!==8&&(Ui={...Ui,pots:[...Ui.pots,n.b],b:Ui.b.map((t,e)=>e===n.b?null:t)},Q.hud()))}}),Rc=()=>ni??Q.S.g.b[0]??[-.635-.12,0],Tp=()=>{let n=Q.S.g.b.map(t=>t&&[...t]);return n[0]=Rc(),n};function Sr(n,t){let e=Math.hypot(n,t)||1;Ie={...Ie,x:n/e,y:t/e},cs(!0),mi()}function Ep(n){let t=n*Math.PI/180;Sr(Ie.x*Math.cos(t)-Ie.y*Math.sin(t),Ie.x*Math.sin(t)+Ie.y*Math.cos(t))}function lv(n,t){let e=Q.S.g.b.map(i=>i&&[...i]);e[0]=null,ni=Bo(e,n,t,Ni(Q.S.g)),he.moveCue(...ni),cs(!0),mi()}function br(){let n=gc(Q.S.g,Q.S.rule);if(!n)return null;let t=Tp(),e=t[0],i=ko(t,e[0],e[1],Ie.x,Ie.y),s=n==="eight"?8:Us.b??i.hit;if(s===null||!t[s])return{b:s,p:Us.p};let r=Us.p;if(r===null){let o=i.hit===s?i.n:[t[s][0]-e[0],t[s][1]-e[1]],a=Math.hypot(...o)||1,l=-9;Mn.forEach((c,h)=>{let f=c.x-t[s][0],u=c.y-t[s][1],d=Math.hypot(f,u),_=(f*o[0]+u*o[1])/d/a;_>l&&(l=_,r=h)})}return{b:s,p:r}}var Fs="";function cs(n){if(!We())return;let t=Q.S.g,e=Qn(t),i=br(),s=Tp();he.setAim({...Ie,p:Un,guide:Q.S.aim},n),he.setMark({hand:e,kitchen:Ni(t),pockets:!!i,b:i&&Q.S.rule==="std"?i.b:null,p:i?.p??null});let r=ko(s,s[0][0],s[0][1],Ie.x,Ie.y),o=t.t,a=r.hit===null?null:Di(r.hit),l="";t.ph!=="break"&&a&&((zo(t)?a==="e":Ds(t,o)?a!=="e":a!==t.grp[o])?l=a==="e"?"\u0627\u0646\u062A\u0628\u0647: \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643\u060C \u0648\u0647\u0630\u0627 \u062E\u0637\u0623":"\u0627\u0646\u062A\u0628\u0647: \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0643":t.ph==="kitchen"&&s[r.hit][0]<=-.635&&r.x<=-.635&&(l="\u0627\u0646\u062A\u0628\u0647: \u0647\u0630\u064A \u0627\u0644\u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u0648\u0644\u0645\u0633\u0647\u0627 \u0645\u0628\u0627\u0634\u0631\u0629 \u062E\u0637\u0623")),l!==Fs?(Fs=l,Q.hud()):Cu()}function cv({ball:n,pocket:t,x:e,y:i}){if(Sn.unlock(),Q.voice?.unlock(),!We())return;let s=gc(Q.S.g,Q.S.rule);if(t!==null&&s){Us={...Us,p:t},cs(!0),mi(!0);return}let r=Rc();if(n!==null){let o=Q.S.g.b[n];return s==="both"&&(Us={b:n,p:null}),Sr(o[0]-r[0],o[1]-r[1])}Math.hypot(e-r[0],i-r[1])>.08&&Sr(e-r[0],i-r[1])}function hv(){let n=Q.S.g;if(Us={b:null,p:null},Un=0,Ie={...Ie,a:0,b:0},Fs="",ni=null,Qn(n)){let o=n.b.map(l=>l&&[...l]),a=o[0];o[0]=null,ni=Bo(o,...a&&n.ph==="hand"?a:[-.635-.12,0],Ni(n)),he.moveCue(...ni)}let t=Rc(),e=n.t,i=null,s=9;for(let o=1;o<16;o++)if(n.b[o]){let a=Di(o);if(n.ph!=="break"&&(zo(n)?a==="e":Ds(n,e)?a!=="e":a!==n.grp[e]))continue;let l=Math.hypot(n.b[o][0]-t[0],n.b[o][1]-t[1]);l<s&&(s=l,i=n.b[o])}let r=n.ph==="break"?[.635,0]:i??[.635,0];Sr(r[0]-t[0],r[1]-t[1])}var _p=0,xp=null;function mi(n){if(!Q.net||!We())return;let t=performance.now(),e=200-(t-_p);if(clearTimeout(xp),e>0){xp=setTimeout(()=>mi(n),e);return}_p=t;let i=s=>Math.round(s*1e5)/1e5;Q.send("c",{q:wr(),x:i(Ie.x),y:i(Ie.y),p:i(Un),a:i(Ie.a),b:i(Ie.b),at:ni&&ni.map(i),c:br()})}setInterval(()=>We()&&mi(!0),3e3);function uv(n,t){if(n.q!==wr()||Q.S.seats[Yo()]?.id!==t||t===Q.me||he.busy||![n.x,n.y,n.p,n.a,n.b].every(Number.isFinite))return;let e=!as;as={x:n.x,y:n.y,p:Math.min(1,Math.max(0,n.p)),a:n.a,b:n.b,at:Array.isArray(n.at)&&n.at.every(Number.isFinite)?n.at:null,c:n.c},as.at&&!he.at(0)&&he.moveCue(...as.at),he.setAim({...as,guide:Q.S.aim},e);let i=n.c&&Number.isInteger(n.c.p)&&n.c.p>=0&&n.c.p<6?n.c:null;he.setMark({hand:!1,kitchen:!1,pockets:!1,p:i?i.p:null,b:i&&Q.S.rule==="std"&&n.c.b>0&&n.c.b<16?n.c.b:null}),Cu()}function fv(){let n=Un;if(Un=0,Ac(),n<.04||!We())return cs(!0);let t=br(),e=Mc(Q.S,{x:Ie.x,y:Ie.y,v:dv(n),a:Ie.a,b:Ie.b,at:Qn(Q.S.g)?ni:null,call:t});if(!e)return cs(!0);he.setAim({...Ie,p:n,guide:"none"},!0),Q.commit(e.S)}var dv=n=>.22+(ep-.22)*n**1.7;function pv({boot:n}){let t=Q.S,e=wr(),i=Wo;if(t.sh&&!t.sh.r){let r=Sc({...t,q:t.q-1,g:{...t.g}},t.sh);t.sh.r=r.r}if(e!==Wo){Wo=e;let[r,o]=i.split(":").map(Number);he.busy&&he.finish(),as=null,he.setAim(null),he.setMark({hand:!1,kitchen:!1,pockets:!1,b:null,p:null}),!n&&t.sh&&r===t.n&&o===t.q-1?(Ui={...yp,b:t.sh.from},he.play(t.sh,{onDone:()=>mv(e)})):(Ui=null,he.place(t.g.b,r!==t.n||t.g.ph==="break"),Xo())}if(yp=t.g,t.e&&Ec!==Tu()&&Ap(n),t.on&&!Mu&&(Mu=!0,Q.sheet==="invite"&&!Q.backTo&&Q.show(null),Q.entered&&!n&&(Q.toast("\u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629"),Sn.join()),Q.mySeat()&&Q.entered&&!tn.get("seen")&&!Q.sheet&&Q.show("tips"),he.busy||Xo()),Q.mySeat()&&t.re.a&&t.re.b&&Gn()){Q.S=_u({...t,seed:t.seed}),Ec="",Q.changed(!0);return}!Gn()&&Q.sheet==="end"&&Q.show(null);let s=Nn();Gn()&&s&&t.re[ss(s)]&&!t.re[s]&&Q.sheet===null&&gp!==t.n&&!he.busy&&(gp=t.n,Q.show("end"))}var yp=null;function mv(n){if(n!==wr())return;let t=Q.S,e=t.sh;Ui=null;for(let r=0;r<16;r++){let o=he.at(r),a=e.r.b[r];(!!o!=!!a||o&&Math.hypot(o[0]-a[0],o[1]-a[1])>1e-6)&&wp++}he.place(t.g.b);let i=e.by===Nn(),s=Gn();if(!s&&Q.entered)if(e.foul){Sn.foul();let r=t.g.t===Nn()?"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F "+(Nn()?"\u062E\u0635\u0645\u0643":Q.nameOf(rs(t)));Q.toast(`\u062E\u0637\u0623: ${_c(e.foul)}.${t.g.ph==="pick"?"":" "+r+(t.g.ph==="kitchen"?" \u0648\u0631\u0627 \u0627\u0644\u062E\u0637":"")}`,4600)}else e.took?Q.toast(i?`\u0635\u0627\u0631\u062A \u0644\u0643 ${Vo[e.took]}`:Nn()?`\u0644\u0643 ${Vo[t.g.grp[Nn()]]}`:`${Vo[e.took]} \u0644\u0640${Q.nameOf(rs(t))}`,4e3):e.say&&Q.toast(e.say);Xo(),s&&Ap(!1),Q.hud()}function Xo(){let n=wr();ei.k!==n&&(ei={k:n,at:Date.now(),guess:Wo===""||!Q.booted}),he.setCan({aim:We(),hand:We()&&Qn(Q.S.g)}),!Q.S.g.b[0]&&qo()&&he.moveCue(-.635-.12,0);let t=ls(),e=n+t;t&&We()&&Tc!==e&&(Tc=e,hv(),!Su&&Q.entered&&Q.S.q&&(Sn.turn(),navigator.userActivation?.hasBeenActive&&navigator.vibrate?.([45,60,45]))),t||(Tc=""),Su=t,Q.hud()}var Tu=()=>{let n=Gn();return n&&`${Q.S.n}:${n.why}`};function Ap(n){let t=Tu();!t||Ec===t||(Ec=t,he.setAim(null),he.setMark({hand:!1,pockets:!1,p:null,b:null}),setTimeout(()=>{if(Tu()===t&&Q.entered){let e=Gn(),i=Nn();n||(!i||e.win===i?Sn.win():Sn.lose()),["invite","people","join","guest"].includes(Q.sheet)||Q.show("end")}},n?0:900))}var vp=-1;setInterval(()=>{let n=Q.S.clock,t=Yt("#clock");if(!Q.room||(t.hidden=!n||!Q.S.on||!!Gn(),t.hidden))return;let e=qo()&&!he.busy,i=e?n*1e3-wu():n*1e3,s=Math.max(0,Math.ceil(i/1e3));if(si("#clock",fn(s)),t.classList.toggle("run",e&&ls()),t.classList.toggle("low",e&&i<8e3),!e||!Q.links||document.hidden&&!ls())return;ls()&&s<=5&&s!==vp&&(vp=s,Sn.tick());let r=Q.present(Yo());if(Q.mySeat()&&(i<=0&&ls()&&!Un||i<(r?-7e3:-2500))){let o=Q.S.g.t,a=yu(Q.S,Au());a&&(Q.commit(a),Sn.foul())}},250);var Mp=0,gv=()=>{let n=Q.S;n.tf&&n.tf===n.q&&Mp!==n.q&&(Mp=n.q,Q.toast(`${_c("time")}. \u0627\u0644\u062F\u0648\u0631 \u0644\u0640${n.g.t===Nn()?"\u0643":Q.nameOf(rs(n))}`.replace("\u0644\u0640\u0643","\u0644\u0643"),4200))},_v=n=>`<i class="ball ${n>8?"t":""}" style="--c:${lc(n)}"><span>${n}</span></i>`;function Sp(n){let t=bu().grp[n],e=t?bu().pots.filter(i=>Di(i)===t):[];return t?`<b>${Vo[t]}</b>${e.length?`<span class="tray">${e.map(_v).join("")}</span>`:""}`:""}var xv=n=>{let t=he.view.port,e=Mn[n];return t?`${n%3===1?"\u0627\u0644\u0648\u0633\u0637":e.x>0?"\u0627\u0644\u0631\u0643\u0646 \u0641\u0648\u0642":"\u0627\u0644\u0631\u0643\u0646 \u062A\u062D\u062A"} ${e.y>0?"\u064A\u0633\u0627\u0631":"\u064A\u0645\u064A\u0646"}`:`${e.y>0?"\u0641\u0648\u0642":"\u062A\u062D\u062A"} ${n%3===1?"\u0641\u064A \u0627\u0644\u0648\u0633\u0637":e.x>0?"\u064A\u0645\u064A\u0646":"\u064A\u0633\u0627\u0631"}`},Rp="";function Cu(){let n=We()?br():as?.c,t=Rp;n&&n.p!==null&&n.p!==void 0&&!Fs&&(t=`${Q.S.rule==="std"&&n.b!==8?n.b?`\u0627\u0644\u0643\u0631\u0629 ${fn(n.b)}`:"\u0628\u062F\u0648\u0646 \u0643\u0631\u0629":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629"} \u0641\u064A \u062C\u064A\u0628 ${xv(n.p)}${We()?". \u0627\u0636\u063A\u0637 \u062C\u064A\u0628 \u062B\u0627\u0646\u064A \u0644\u0648 \u062A\u0628\u064A":""}`),si("#hint",Fs&&We()?Fs:t)}function yv(){let n=Q.S,t=bu(),e=Q.mySeat(),i=Nn(),s=Gn(),r=Yo(),o=ls(),a=Q.entered&&!e,l=os(),c=i??"a",h=ss(c),f=he.busy,u="",d="",_=Q.nameOf(r);if(!Q.links)u=Q.net?"\u0646\u0648\u0635\u0651\u0644\u0643 \u0628\u0627\u0644\u062C\u0644\u0633\u0629\u2026":"";else if(Q.kind==="p"&&a&&!n.on)u="\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026";else if(!n.on)u=l?`\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646\u060C ${fn(Q.seatsNow().filter(w=>n.seats[w]).length)} \u0645\u0646 \u0664`:a?"\u0645\u0627 \u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0644\u0644\u062D\u064A\u0646":"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0635\u0627\u062D\u0628\u0643\u2026";else if(f)u=n.sh?.by===i?l?"\u0636\u0631\u0628\u0629 \u0641\u0631\u064A\u0642\u0643":"\u0636\u0631\u0628\u062A\u0643":l||a?"\u0627\u0644\u0643\u0631\u0627\u062A \u062A\u062A\u062D\u0631\u0643":"\u0636\u0631\u0628\u0629 \u062E\u0635\u0645\u0643";else if(s)u=i?s.win===i?l?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":l?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${l?s.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":Q.nameOf(s.win+"1")}`,d=bp[s.why];else if(t.ph==="pick")u=o?"\u0627\u062E\u062A\u0631":`${_} \u064A\u062E\u062A\u0627\u0631`,d=n.sh?.say??"";else{u=o?t.ph==="break"?"\u062F\u0648\u0631\u0643\u060C \u0627\u0643\u0633\u0631":"\u062F\u0648\u0631\u0643":`\u062F\u0648\u0631 ${_}`;let w=i&&t.grp[i];o&&Qn(t)?d=Ni(t)?"\u062D\u0637 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u062B\u0645 \u0635\u0648\u0651\u0628 \u0648\u0627\u0636\u0631\u0628":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643: \u0627\u0633\u062D\u0628\u0647\u0627 \u0644\u0644\u0645\u0643\u0627\u0646 \u0627\u0644\u0644\u064A \u062A\u0628\u064A":o&&rs(n)!==e?d=`\u062A\u0644\u0639\u0628 \u0639\u0646 ${Q.nameOf(rs(n))} \u0644\u064A\u0646 \u064A\u0631\u062C\u0639`:w?d=Ds(t,i)?"\u062E\u0644\u0651\u0635\u062A \u0645\u062C\u0645\u0648\u0639\u062A\u0643\u060C \u0628\u0627\u0642\u064A \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629":`\u0644\u0643 ${Vo[w]}\u060C ${ov(mc(t,i))}`:t.ph!=="break"&&(d="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629: \u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0627\u0644\u0645\u062C\u0645\u0648\u0639\u0629"),a&&(d="\u0623\u0646\u062A \u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646")}si("#status",u),Rp=d,document.body.classList.toggle("mine",o),document.body.classList.toggle("can",We()&&!Q.sheet),o||(Fs=""),Cu();let S=w=>Q.seatsNow().filter(M=>M[0]===w).map(M=>Q.chip(M,qo()&&r===M?"turn":"")).join("");ds("#foeWho",S(h)),ds("#foeSide",Sp(h)),Yt("#mates").hidden=!(l||a),ds("#meWho",l||a?S(c):""),ds("#meSide",Sp(c));let m=Yt("#picks"),g=Ru();m.hidden=!g,g&&ds("#picks",vr[t.pk.k].map(([w,M])=>`<button data-pick="${w}">${M}</button>`).join(""));let x=Yt("#spin");if(x.hidden=!We(),x.style.setProperty("--a",Ie.a),x.style.setProperty("--b",Ie.b),he.setCan({aim:We(),hand:We()&&Qn(n.g)}),gv(),!f&&Wo){let w=wr()+o;(o!==Su||o&&We()&&Tc!==w)&&Xo()}}var Eu=null;function Cp(n){Eu=n;let t=he.rect(),e=Yt("#pow").style,i=Yt("#fine").style,s=(o,a,l)=>Math.max(a,Math.min(l,o)),r=(t.port?t.h:t.w)/2-t.s*.2;if(Yt("#fine").classList.toggle("h",!t.port),t.port){let o=t.y+t.h/2+t.s*.085,a=r-t.s*.06;Object.assign(e,{top:o+"px",height:a+"px",left:Math.min(innerWidth-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{top:o+"px",height:a+"px",left:Math.max(2,t.x+t.rail-46)+"px",width:"44px"})}else{let o=t.h-t.s*.42;Object.assign(e,{top:t.y+t.s*.21+"px",height:o+"px",left:Math.min(innerWidth-n.col-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{left:t.x+t.w/2+t.s*.085+"px",width:r-t.s*.06+"px",top:(he.view.top?Math.min(innerHeight-46,t.y+t.h-t.rail+2):innerHeight-50)+"px",height:"44px"})}}var vv=()=>["a","b"].map((n,t)=>({h:`\u0627\u0644\u0641\u0631\u064A\u0642 ${fn(t+1)}`,seats:Q.seatsNow().filter(e=>e[0]===n)})),Q=Gu({sfx:Sn,title:["\u0628\u0644\u064A\u0627\u0631\u062F\u0648","Billiards"],defaults:{mode:1,rule:"free",clock:0,aim:"long"},fresh:Ho,valid:xc,merge:gu,stamp:mu,newerPerm:yc,seats:n=>dc[n.mode],groups:vv,showSeats:()=>os(),twoTeams:os,nameFor:n=>Q.S.mode===1?Q.mySeat()?"\u062E\u0635\u0645\u0643":n==="a1"?"\u0627\u0644\u0644\u0627\u0639\u0628 \u0661":"\u0627\u0644\u0644\u0627\u0639\u0628 \u0662":"\u0644\u0627\u0639\u0628 "+fn(dc[2].indexOf(n)+1),resumable:n=>n.on&&!Go(n),isOver:()=>!!Gn(),canStart:()=>os()&&["b1","b2"].some(Q.present),ruleText:av,onState:pv,hud:yv,create:(n,t,e)=>{let i=Ho({...t,sv:1,h:n,seed:Au()});return i.seats={...i.seats,a1:{id:n,nm:e}},i},keep:()=>ei,restore(n){n?.k&&(ei=n)},hiExtra:()=>({tk:ei.k,el:wu()}),onHi(n){ei.guess&&n.tk===ei.k&&n.el>wu()&&(ei.at=Date.now()-Math.min(n.el,12e4),ei.guess=!1)},onMsg(n,t,e){n==="c"&&uv(t,e)},onEnter(n){Mu=Q.S.on&&n!=="new",(n==="in"||n==="new"||n==="back")&&(he.view.top||he.setTop(!0)),n==="in"&&Q.S.on&&!he.busy&&setTimeout(Xo,0)},words:{home:"\u0627\u0644\u0643\u0631\u0629 \u0668\u060C \u0644\u0627\u0639\u0628 \u0636\u062F \u0644\u0627\u0639\u0628 \u0623\u0648 \u0641\u0631\u064A\u0642\u064A\u0646\u060C \u0628\u0631\u0627\u0628\u0637 \u0648\u0627\u062D\u062F\u060C \u0648\u062A\u062A\u0643\u0644\u0645\u0648\u0646 \u0648\u0623\u0646\u062A\u0645 \u062A\u0644\u0639\u0628\u0648\u0646.",pLink:()=>os()?"\u0643\u0644 \u0648\u0627\u062D\u062F \u064A\u062E\u062A\u0627\u0631 \u0641\u0631\u064A\u0642\u0647":"\u0623\u0648\u0644 \u0648\u0627\u062D\u062F \u064A\u0641\u062A\u062D\u0647 \u064A\u0644\u0639\u0628 \u0636\u062F\u0643",gLink:"\u064A\u0634\u0648\u0641\u0648\u0646 \u0627\u0644\u0644\u0639\u0628 \u0648\u064A\u0633\u0645\u0639\u0648\u0646\u0643\u0645\u060C \u0648\u0645\u0627 \u064A\u0644\u0639\u0628\u0648\u0646",start:()=>"\u0627\u0628\u062F\u0623 \u0628\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646 \u0627\u0644\u0645\u0648\u062C\u0648\u062F\u064A\u0646",waits:"\u0647\u0648 \u064A\u0646\u062A\u0638\u0631\u0643 \u0639\u0644\u0649 \u0627\u0644\u0637\u0627\u0648\u0644\u0629."},setup:n=>`${Cr("mode","\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646",[[1,"\u0644\u0627\u0639\u0628 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"],[2,"\u0644\u0627\u0639\u0628\u064A\u0646 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"]],n.mode)}${Cr("rule","\u0627\u0644\u0642\u0627\u0646\u0648\u0646",[["free","\u062D\u0631"],["std","\u0631\u0633\u0645\u064A"]],n.rule)}<p class="sub">${n.rule==="std"?"\u0643\u0644 \u0636\u0631\u0628\u0629 \u062A\u062D\u062F\u062F \u0627\u0644\u0643\u0631\u0629 \u0648\u0627\u0644\u062C\u064A\u0628.":"\u062A\u062D\u062F\u062F \u062C\u064A\u0628 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0628\u0633."}</p>${Cr("clock","\u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629",[[0,"\u0628\u062F\u0648\u0646"],[30,"\u0663\u0660 \u062B\u0627\u0646\u064A\u0629"],[60,"\u0666\u0660 \u062B\u0627\u0646\u064A\u0629"]],n.clock)}${Cr("aim","\u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628",[["long","\u0637\u0648\u064A\u0644"],["short","\u0642\u0635\u064A\u0631"],["none","\u0628\u062F\u0648\u0646"]],n.aim)}`,tips:()=>[["\u0627\u0644\u062A\u0635\u0648\u064A\u0628:","\u0627\u0633\u062D\u0628 \u0623\u0635\u0628\u0639\u0643 \u0641\u064A \u0623\u064A \u0645\u0643\u0627\u0646 \u062D\u0648\u0644 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u0644\u0639\u0635\u0627 \u062A\u0644\u0641 \u0645\u0639\u0643. \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u062F\u0631\u0651\u062C \u0644\u0644\u0636\u0628\u0637 \u0627\u0644\u062F\u0642\u064A\u0642."],["\u0627\u0644\u0642\u0648\u0629:","\u0627\u0633\u062D\u0628 \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u0644\u0648\u0651\u0646 \u0644\u062A\u062D\u062A \u0648\u0627\u0641\u0644\u062A\u0647. \u062A\u0631\u062C\u0651\u0639\u0647 \u0644\u0644\u0628\u062F\u0627\u064A\u0629 \u062A\u0644\u063A\u064A \u0627\u0644\u0636\u0631\u0628\u0629."],["\u0645\u0643\u0627\u0646 \u0627\u0644\u0636\u0631\u0628:","\u0627\u0636\u063A\u0637 \u0635\u0648\u0631\u0629 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u062E\u062A\u0631 \u0648\u064A\u0646 \u062A\u0636\u0631\u0628\u0647\u0627."],["\u0627\u0644\u0641\u0648\u0632:","\u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0644\u0643 \u0627\u0644\u0633\u0627\u062F\u0629 \u0623\u0648 \u0627\u0644\u0645\u062E\u0637\u0637\u0629. \u062E\u0644\u0651\u0635\u0647\u0627\u060C \u062B\u0645 \u062F\u062E\u0651\u0644 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0644\u064A \u062A\u062D\u062F\u062F\u0647."],["\u0627\u0644\u062E\u0637\u0623:","\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062A\u062F\u062E\u0644\u060C \u0623\u0648 \u062A\u0644\u0645\u0633 \u0643\u0631\u0629 \u062E\u0635\u0645\u0643 \u0623\u0648\u0644\u060C \u0623\u0648 \u0645\u0627 \u062A\u0648\u0635\u0644 \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629. \u0648\u0642\u062A\u0647\u0627 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F \u062E\u0635\u0645\u0643."]],sheets:{menu(){let n=Nn(),t=qo()&&n;return`<h2>\u062E\u064A\u0627\u0631\u0627\u062A</h2><div class="list">${Ee("invite",Q.full()?"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641":"\u0627\u062F\u0639\u064F \u0644\u0627\u0639\u0628\u064A\u0646 \u0623\u0648 \u0636\u064A\u0648\u0641")}${Ee("people",Q.amBoss()?"\u0627\u0644\u062D\u0636\u0648\u0631 \u0648\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0644\u062D\u0636\u0648\u0631")}${Ee("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}${t?Ee("quit",Mr?"\u0645\u062A\u0623\u0643\u062F\u061F \u0627\u0636\u063A\u0637 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0627\u0646\u0633\u062D\u0627\u0628":os()?"\u0627\u0646\u0633\u062D\u0627\u0628 \u0627\u0644\u0641\u0631\u064A\u0642":"\u0627\u0646\u0633\u062D\u0628","danger"):""}${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},end(){let n=Gn();if(!n)return"";let t=Nn(),e=os(),i=vc(Q.S),[s,r]=t==="b"?[i[1],i[0]]:i,o=e?n.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":Q.nameOf(n.win+"1"),a=t?n.win===t?e?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":e?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${o}`,l=n.why==="resign"&&t?n.win===t?e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A \u0627\u0646\u0633\u062D\u0628":"\u062E\u0635\u0645\u0643 \u0627\u0646\u0633\u062D\u0628":"\u0627\u0646\u0633\u062D\u0628\u062A \u0645\u0646 \u0627\u0644\u0644\u0639\u0628\u0629":bp[n.why],c=Q.S.n>1?`<p>\u0627\u0644\u0645\u062C\u0645\u0648\u0639 \u0628\u0639\u062F ${Q.S.n===2?"\u0644\u0639\u0628\u062A\u064A\u0646":fn(Q.S.n)+(Q.S.n>10?" \u0644\u0639\u0628\u0629":" \u0623\u0644\u0639\u0627\u0628")}: ${t?`${e?"\u0641\u0631\u064A\u0642\u0643":"\u0623\u0646\u062A"} ${fn(s)}\u060C ${e?"\u0627\u0644\u062B\u0627\u0646\u064A":"\u062E\u0635\u0645\u0643"} ${fn(r)}`:`${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":Q.nameOf("a1")} ${fn(i[0])}\u060C ${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":Q.nameOf("b1")} ${fn(i[1])}`}.</p>`:"";return`<h2>${a}</h2><p>${l}.</p>${c}<div class="row">${t?Ee("again",Q.S.re[t]?"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0637\u0631\u0641 \u0627\u0644\u062B\u0627\u0646\u064A\u2026":Q.S.re[ss(t)]?"\u064A\u0628\u0648\u0646 \u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629\u060C \u0627\u0628\u062F\u0623":"\u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629","main"):""}${Ee("close","\u0634\u0641 \u0627\u0644\u0637\u0627\u0648\u0644\u0629")}</div>`}},act:{quit(){if(!Mr){Mr=!0,Q.show("menu",!0),setTimeout(()=>{Mr=!1,Q.sheet==="menu"&&Q.show("menu",!0)},4e3);return}Mr=!1,Q.show(null),Q.commit({...Q.S,e:{r:"resign",by:Nn()}})},again(){Q.commit({...Q.S,re:{...Q.S.re,[Nn()]:1}}),Q.sheet==="end"&&Q.show("end",!0)}},onMenu(){if(Gn()&&Q.sheet===null)return Q.backTo=null,Q.show("end"),!0;Mr=!1},onSheet(){setTimeout(()=>Q.hud(),0)},inset(n){let t=n.home,e=Math.min(n.sheet,n.H*.62);he.setInset(n.wide?{t:8,b:8,l:8,r:(t?Math.max(n.sheetW,n.col):n.col)+8}:{t:t?14:n.foe+5,b:t?e+8:n.dock+5,l:7,r:7}),Cp(n)}}),Ac=()=>{let n=Yt("#pow");n.style.setProperty("--p",Un),si("#powN",Un?fn(Math.round(Un*100)):"\u0627\u0644\u0642\u0648\u0629"),n.setAttribute("aria-valuenow",Math.round(Un*100))};Ac();{let n=Yt("#pow"),t=null;n.addEventListener("pointerdown",e=>{We()&&(Sn.unlock(),n.setPointerCapture(e.pointerId),t={id:e.pointerId,y:e.clientY})}),n.addEventListener("pointermove",e=>{!t||e.pointerId!==t.id||(Un=Math.max(0,Math.min(1,(e.clientY-t.y)/(n.offsetHeight*.8))),Ac(),cs(!0),mi())}),n.addEventListener("pointerup",e=>{t&&(t=null,fv())}),n.addEventListener("pointercancel",()=>{t=null,Un=0,Ac(),cs(!0),mi(!0)})}{let n=Yt("#fine"),t=null,e=0;n.addEventListener("pointerdown",i=>{We()&&(n.setPointerCapture(i.pointerId),t=[i.clientX,i.clientY])}),n.addEventListener("pointermove",i=>{if(!t)return;let s=n.classList.contains("h"),r=s?i.clientX-t[0]:i.clientY-t[1];t=[i.clientX,i.clientY],e=(e+r)%12,n.style.setProperty("--o",e),Ep(r*.035)});for(let i of["pointerup","pointercancel"])n.addEventListener(i,()=>{t=null,mi(!0)})}{let n=Yt("#spinPop"),t=Yt("#spinBall"),e=(o,a)=>{let l=Math.hypot(o,a),c=l>.3?.3/l:1;Ie={...Ie,a:o*c/.6,b:a*c/.6},i(),cs(!0),mi()},i=()=>{t.style.setProperty("--a",Ie.a*.6),t.style.setProperty("--b",Ie.b*.6);let o=Yt("#spin").style;o.setProperty("--a",Ie.a*.6),o.setProperty("--b",Ie.b*.6)};Yt("#spin").onclick=()=>{We()&&(i(),n.hidden=!1)};let s=!1,r=o=>{let a=t.getBoundingClientRect();e((o.clientX-a.left)/a.width-.5,.5-(o.clientY-a.top)/a.height)};t.addEventListener("pointerdown",o=>{s=!0,t.setPointerCapture(o.pointerId),r(o)}),t.addEventListener("pointermove",o=>s&&r(o));for(let o of["pointerup","pointercancel"])t.addEventListener(o,()=>s=!1);Yt("#spinMid").onclick=()=>e(0,0),Yt("#spinOk").onclick=()=>n.hidden=!0,n.addEventListener("click",o=>{o.target===n&&(n.hidden=!0)})}Yt("#picks").onclick=n=>{let t=n.target.closest("[data-pick]")?.dataset.pick;if(!t||!Ru())return;let e=xu(Q.S,t,Au());e&&Q.commit(e)};Yt("#flip").onclick=()=>{he.setTop(!he.view.top),tn.set("cue",!he.view.top)};Yt("#reset").onclick=()=>he.resetView();addEventListener("keydown",n=>{if(n.target.tagName!=="INPUT"){if(n.key==="Escape"&&["menu","install","qr","people","tips"].includes(Q.sheet))return Q.sheet==="tips"?Q.ACT.tipsOk():Q.ACT.close();We()&&(n.key==="ArrowLeft"||n.key==="ArrowRight")&&(n.preventDefault(),Ep((n.key==="ArrowLeft"?1:-1)*(n.shiftKey?1:.1)))}});he.place(pc(7),!0);he.setTop(!1,!0);he.start();Q.start();window.__game={A:Q,stage:he,Q:vu,get S(){return Q.S},get me(){return Q.me},get links(){return Q.links},get drift(){return wp},get aim(){return Ie},get T(){return ei},mySeat:Q.mySeat,boss:Q.boss,guests:Q.guests,peers:Q.peers,canShoot:We,canPick:Ru,mover:Yo,call:br,get power(){return Un},get spot(){return ni},get remote(){return as},aimAt(n,t){let e=Rc();Sr(n-e[0],t-e[1])},shoot(n,t,e,i={}){let s=Mc(Q.S,{x:n,y:t,v:e,a:0,b:0,at:Qn(Q.S.g)?ni:null,call:br(),...i});return s&&Q.commit(s.S),!!s}};})();
