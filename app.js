(()=>{var Up=Object.defineProperty;var Fp=(n,t)=>{for(var e in t)Up(n,e,{get:t[e],enumerable:!0})};var Fu="billiards1/",Ou="billiards:";var Nc=new TextEncoder,Bu=new TextDecoder,ku={brokers:["wss://broker.hivemq.com:8884/mqtt","wss://broker.emqx.io:8084/mqtt","wss://test.mosquitto.org:8081/mqtt"],eager:2,ice:[{urls:"stun:stun.l.google.com:19302"},{urls:"stun:stun.cloudflare.com:3478"}]},cs=(n=10)=>[...crypto.getRandomValues(new Uint8Array(n))].map(t=>"23456789abcdefghjkmnpqrstuvwxyz"[t%31]).join(""),Uc=class{constructor(t,e,{onMsg:i,onUp:s,onDown:r}){Object.assign(this,{url:t,topic:e,onMsg:i,onUp:s,onDown:r}),this.up=!1,this.tries=0,this.dead=!1,this.open()}open(){if(this.dead)return;clearTimeout(this.retry);let t;try{t=new WebSocket(this.url,"mqtt")}catch{return this.again()}this.ws=t,t.binaryType="arraybuffer",this.buf=new Uint8Array(0),this.guard=setTimeout(()=>this.up||t.close(),14e3),t.onopen=()=>this.raw(16,[...ea("MQTT"),4,2,0,40,...ea("bil"+cs(14))]),t.onmessage=e=>this.feed(new Uint8Array(e.data)),t.onclose=()=>{this.ws===t&&(clearInterval(this.ping),clearTimeout(this.guard),this.up&&(this.up=!1,this.onDown?.()),this.again())},t.onerror=()=>{}}again(){this.dead||(this.retry=setTimeout(()=>this.open(),Math.min(1e3*1.7**this.tries++,15e3)))}kick(){this.dead||(!this.ws||this.ws.readyState>1?(this.tries=0,this.open()):this.up&&this.probe())}probe(){this.pong=!1,this.raw(192,[]),setTimeout(()=>{if(!this.pong&&this.up){let t=this.ws;this.up=!1,this.ws=null;try{t.close()}catch{}this.onDown?.(),this.tries=0,this.open()}},3500)}close(){this.dead=!0,clearInterval(this.ping),clearTimeout(this.retry),clearTimeout(this.guard);try{this.ws?.close()}catch{}}raw(t,e){if(this.ws?.readyState!==1)return;let i=[],s=e.length;do{let o=s%128;s>>=7,s&&(o|=128),i.push(o)}while(s);let r=new Uint8Array(1+i.length+e.length);r[0]=t,r.set(i,1),r.set(e,1+i.length),this.ws.send(r)}pub(t,e,i){if(!this.up)return!1;let s=ea(t),r=new Uint8Array(s.length+e.length);return r.set(s),r.set(e,s.length),this.raw(i?49:48,r),!0}feed(t){let e=new Uint8Array(this.buf.length+t.length);e.set(this.buf),e.set(t,this.buf.length);let i=0;for(;e.length-i>=2;){let s=0,r=1,o=i+1,a;do{if(o>=e.length){this.buf=e.slice(i);return}a=e[o++],s+=(a&127)*r,r*=128}while(a&128);if(o+s>e.length)break;this.packet(e[i],e.subarray(o,o+s)),i=o+s}this.buf=e.slice(i)}packet(t,e){let i=t>>4;if(i===2){if(e[1])return this.ws.close();this.raw(130,[0,1,...ea(this.topic+"/#"),0]),this.ping=setInterval(()=>this.raw(192,[]),25e3)}else if(i===9)this.up=!0,this.tries=0,clearTimeout(this.guard),this.onUp?.();else if(i===13)this.pong=!0;else if(i===3){let s=e[0]<<8|e[1];this.pong=!0,this.onMsg(Bu.decode(e.subarray(2,2+s)),e.slice(2+s))}}},ea=n=>{let t=Nc.encode(n);return[t.length>>8,t.length&255,...t]};async function zu(n,t,{onJson:e,onAudio:i,onLink:s,cfg:r}){let o=async x=>new Uint8Array(await crypto.subtle.digest("SHA-256",Nc.encode(Ou+x+":"+n))),a=Fu+[...(await o("topic")).slice(0,12)].map(x=>x.toString(16).padStart(2,"0")).join(""),l=await crypto.subtle.importKey("raw",await o("key"),"AES-GCM",!1,["encrypt","decrypt"]),c=async x=>{let w=crypto.getRandomValues(new Uint8Array(12)),v=new Uint8Array(await crypto.subtle.encrypt({name:"AES-GCM",iv:w},l,x)),R=new Uint8Array(12+v.length);return R.set(w),R.set(v,12),R},h=async x=>new Uint8Array(await crypto.subtle.decrypt({name:"AES-GCM",iv:x.slice(0,12)},l,x.slice(12))),d=new Set,u=[];async function f(x,w){try{let v=await h(w),R=x.slice(a.length+1);if(R[0]==="a")return i?.(v,R.slice(2));let T=JSON.parse(Bu.decode(v));if(T.f===t||d.has(T.q))return;d.add(T.q),d.size>400&&d.delete(d.values().next().value),e(T.k,T.d,T.f,T.r)}catch{}}let _=()=>s?.(u.filter(x=>x.up).length),M=x=>u.push(new Uc(x,a,{onMsg:f,onUp:()=>{_(),m.onUp?.()},onDown:_})),m={get online(){return u.some(x=>x.up)},get brokers(){return u.map((x,w)=>x.up?r.brokers.indexOf(x.url):-1).filter(x=>x>=0)},async send(x,w,v,R){let T=await c(Nc.encode(JSON.stringify({f:t,q:cs(8),k:x,d:w,r:v}))),p=`${a}/${R?x+"/"+v:x}`;for(let y of u)y.pub(p,T,!!R)},async audio(x,w,v){let R=await c(x),T=u.filter(E=>E.up),p=E=>r.brokers.indexOf(E.url),y=w.filter(E=>E.length);for(;y.length;){let E=T.map(A=>[A,y.filter(C=>C.includes(p(A))).length]).sort((A,C)=>C[1]-A[1])[0];if(!E?.[1])break;E[0].pub(a+"/a/"+v,R),y=y.filter(A=>!A.includes(p(E[0])))}},kick(){u.forEach(x=>x.kick())},close(){u.forEach(x=>x.close()),clearTimeout(g)}};r.brokers.slice(0,r.eager).forEach(M);let g=setTimeout(()=>{m.online||r.brokers.slice(r.eager).forEach(M)},6e3);return m}var Fc=[];for(let n=0,t=7;n<89;n++)Fc.push(Math.min(32767,Math.round(t))),t=Math.max(t+1,t*1.1);var Hu=[-1,-1,-1,-1,2,4,6,8],na=(n,t,e)=>n<t?t:n>e?e:n;function Op(n){let t=n[0],e=20,i=new Uint8Array(4+n.length/2);i[0]=t&255,i[1]=t>>8&255,i[2]=e;for(let s=0;s<n.length;s++){let r=n[s]-t,o=0,a=Fc[e],l=a>>3;r<0&&(o=8,r=-r),r>=a&&(o|=4,r-=a,l+=a),r>=a>>1&&(o|=2,r-=a>>1,l+=a>>1),r>=a>>2&&(o|=1,l+=a>>2),t=na(o&8?t-l:t+l,-32768,32767),e=na(e+Hu[o&7],0,88),i[4+(s>>1)]|=s&1?o<<4:o}return i}function Bp(n){let t=(n[0]|n[1]<<8)<<16>>16,e=n[2],i=new Float32Array((n.length-4)*2);for(let s=0;s<i.length;s++){let r=n[4+(s>>1)]>>(s&1?4:0)&15,o=Fc[e],a=o>>3;r&4&&(a+=o),r&2&&(a+=o>>1),r&1&&(a+=o>>2),t=na(r&8?t-a:t+a,-32768,32767),e=na(e+Hu[r&7],0,88),i[s]=t/32768}return i}var kp=`registerProcessor('tap', class extends AudioWorkletProcessor{constructor(){super();this.o=new Int16Array(1600);this.n=0;this.s=0;this.c=0;this.t=0;this.k=sampleRate/16000}
process(i){const x=i[0][0];if(x)for(let j=0;j<x.length;j++){this.s+=x[j];this.c++;this.t++;if(this.t>=this.k){this.t-=this.k;const v=this.s/this.c;this.s=this.c=0;this.o[this.n++]=Math.max(-1,Math.min(1,v))*32767;if(this.n===1600){this.port.postMessage(this.o.slice());this.n=0}}}return true}})`;function Gu({me:n,canTalk:t,ice:e,send:i,relay:s,onChange:r}){let o="all",a=null,l=null,c=null,h=!1,d=null,u=null,f=0,_=0,M=!1,m=new Map,g=new Map,x=document.createElement("div");x.hidden=!0,document.body.append(x);let w=()=>r?.(),v=N=>o==="all"||N.mate,R=()=>{for(let N of m.values())N.sender?.replaceTrack(c&&v(N)?c:null).catch(()=>{})};function T(){let N=!a;if(a??(a=new(window.AudioContext||window.webkitAudioContext)),a.state!=="running"&&a.resume().catch(()=>{}),N)for(let F of m.values())F.watch();return a}let p=N=>{let F=a.createAnalyser();return F.fftSize=512,N.connect(F),F},y=N=>{if(!N)return 0;let F=new Float32Array(N.fftSize);N.getFloatTimeDomainData(F);let L=0;for(let q of F)L+=q*q;return Math.min(1,Math.sqrt(L/F.length)*7)},E=N=>new Promise(F=>{if(N.iceGatheringState==="complete")return F();let L=setTimeout(F,2200);N.addEventListener("icegatheringstatechange",()=>N.iceGatheringState==="complete"&&(clearTimeout(L),F()))});class A{constructor(F){Object.assign(this,F,{mode:"connecting",pc:null,pid:null,sender:null,answer:null,remote:null,an:null,fails:0,nextT:0,rxLevel:0,rxAt:0,pad:.22,seen:[],dead:!1}),this.start()}start(){if(this.relayOnly){this.mode="relay",U();return}this.offerer?this.connect():this.wait=setTimeout(()=>!this.dead&&this.mode==="connecting"&&this.giveUp(),15e3)}drop(){clearTimeout(this.timer),this.pc&&(this.pc.onconnectionstatechange=this.pc.ontrack=null,this.pc.close()),this.pc=this.sender=null}end(){this.dead=!0,clearTimeout(this.retry),clearTimeout(this.wait),this.drop(),this.el?.remove(),this.node?.disconnect()}set(F){this.mode!==F&&(this.mode=F,U(),w())}fresh(F){this.drop(),this.pid=F;let L=this.pc=new RTCPeerConnection({iceServers:e});return L.ontrack=q=>{this.remote=q.streams[0]??new MediaStream([q.track]),this.el||(this.el=Object.assign(document.createElement("audio"),{autoplay:!0}),this.el.setAttribute("playsinline",""),x.append(this.el)),this.el.srcObject=this.remote,this.play(),this.watch()},L.onconnectionstatechange=()=>{if(this.pc!==L)return;let q=L.connectionState;q==="connected"?(clearTimeout(this.timer),this.fails=0,this.set("direct")):q==="failed"?this.giveUp():q==="disconnected"&&(clearTimeout(this.timer),this.timer=setTimeout(()=>this.pc===L&&L.connectionState!=="connected"&&this.giveUp(),4e3))},this.timer=setTimeout(()=>this.pc===L&&L.connectionState!=="connected"&&this.giveUp(),12e3),this.mode!=="relay"&&this.set("connecting"),L}giveUp(){this.drop(),!this.dead&&(this.fails++,this.set("relay"),this.offerer&&(clearTimeout(this.retry),this.retry=setTimeout(()=>!this.dead&&this.mode!=="direct"&&this.connect(),Math.min(15e3*this.fails,6e4))))}async connect(){let F=Math.random().toString(36).slice(2,9),L=this.fresh(F);try{let q=L.addTransceiver("audio",{direction:this.talks?"sendrecv":"sendonly"});if(this.sender=q.sender,c&&v(this)&&await this.sender.replaceTrack(c),await L.setLocalDescription(await L.createOffer()),await E(L),this.pc!==L)return;let X={k:"offer",id:F,sdp:L.localDescription.sdp};i(this.id,X);for(let tt of[3e3,6500])setTimeout(()=>this.pc===L&&L.signalingState==="have-local-offer"&&i(this.id,X),tt)}catch{this.pc===L&&this.giveUp()}}async signal(F){try{if(F.k==="offer"&&!this.offerer){if(this.pc&&F.id===this.pid){this.answer?.id===this.pid&&i(this.id,this.answer);return}let L=this.fresh(F.id);await L.setRemoteDescription({type:"offer",sdp:F.sdp}),this.said=t();let q=L.getTransceivers()[0];if(this.said?(q.direction="sendrecv",this.sender=q.sender,c&&v(this)&&await this.sender.replaceTrack(c)):q.direction="recvonly",await L.setLocalDescription(await L.createAnswer()),await E(L),this.pc!==L)return;this.answer={k:"answer",id:F.id,sdp:L.localDescription.sdp},i(this.id,this.answer)}else F.k==="again"&&this.offerer?performance.now()-(this.redo??-9e9)>1500&&(this.redo=performance.now(),clearTimeout(this.retry),this.connect()):F.k==="answer"&&this.offerer&&F.id===this.pid&&this.pc?.signalingState==="have-local-offer"&&await this.pc.setRemoteDescription({type:"answer",sdp:F.sdp})}catch{this.giveUp()}}play(){this.el?.play().then(()=>{M&&(M=!1,w())}).catch(F=>{F.name==="NotAllowedError"&&!M&&(M=!0,w())})}watch(){if(!a&&this.remote&&navigator.userActivation?.hasBeenActive)return void T();!a||!this.remote||(this.node?.disconnect(),this.node=a.createMediaStreamSource(this.remote),this.an=p(this.node))}hear(F){if(this.mode==="direct")return;let L=F[3];if(this.seen.includes(L))return;this.seen.push(L),this.seen.length>12&&this.seen.shift();let q=T();if(q.state!=="running"){M||(M=!0,w());return}let X=Bp(F),tt=q.createBuffer(1,X.length,16e3);tt.copyToChannel(X,0);let ht=q.createBufferSource();ht.buffer=tt,ht.connect(q.destination);let St=q.currentTime;if(this.nextT<St+.02?((this.nextT?St-this.nextT:9)<1.2&&(this.pad=Math.min(.6,this.pad+.09)),this.nextT=St+this.pad):this.pad>.22&&(this.pad-=.002),this.nextT>St+1.2)return;ht.start(this.nextT),this.nextT+=tt.duration;let Ft=0;for(let J of X)Ft+=J*J;this.rxLevel=Math.min(1,Math.sqrt(Ft/X.length)*7),this.rxAt=performance.now()}get level(){return this.mode==="direct"?y(this.an):performance.now()-this.rxAt<260?this.rxLevel:0}}function C(N){let F=new Map(N.map(L=>[L.id,L]));for(let[L,q]of m){let X=F.get(L);!X||X.sn!==q.sn||X.offerer!==q.offerer||X.talks!==q.talks?(q.end(),m.delete(L),w()):(q.mate!==X.mate&&(q.mate=X.mate,R()),q.mine!==X.mine&&(q.mine=X.mine,!q.offerer&&q.answer&&q.said!==X.mine&&i(L,{k:"again"})))}for(let[L,q]of F)if(!m.has(L)){let X=new A(q);m.set(L,X);let tt=g.get(L);g.delete(L),tt&&!X.offerer&&performance.now()-tt.at<12e3&&X.signal(tt.m)}}async function O(N){if(N&&!c){if(!navigator.mediaDevices?.getUserMedia)throw Object.assign(new Error,{name:"Unsupported"});l=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:!0,noiseSuppression:!0,autoGainControl:!0}}),c=l.getAudioTracks()[0],c.onended=()=>{c=null,h=!1,u?.disconnect(),u=null;for(let F of m.values())F.sender?.replaceTrack(null).catch(()=>{});w()},T(),d=p(a.createMediaStreamSource(l)),R()}h=N,c&&(c.enabled=N),U(),w()}let H=()=>t()?[...m.values()].filter(N=>N.mode==="relay"&&v(N)).map(N=>N.id):[];async function U(){if(!(!(h&&c&&H().length)||u))try{T();let N=URL.createObjectURL(new Blob([kp],{type:"text/javascript"}));if(await a.audioWorklet.addModule(N),URL.revokeObjectURL(N),u||!l)return;u=new AudioWorkletNode(a,"tap",{numberOfOutputs:0}),a.createMediaStreamSource(l).connect(u),u.port.onmessage=F=>{let L=h?H():[];if(!L.length)return;let q=F.data,X=0;for(let tt=0;tt<q.length;tt+=4)X+=q[tt]*q[tt];if(Math.sqrt(X/(q.length/4))>220&&(f=performance.now()),performance.now()-f<700){let tt=Op(q);tt[3]=_=_+1&255,s(tt,L,o)}}}catch{u=null}}return{setPeers:C,setMic:O,links:m,get scope(){return o},setScope(N){o!==N&&(o=N,R(),U(),w())},onSignal(N,F){let L=m.get(N);F.k==="offer"&&(!L||L.offerer)?g.set(N,{m:F,at:performance.now()}):L?.signal(F)},onRelay(N,F){m.get(N)?.hear(F)},get micOn(){return h},get blocked(){return M},mode(N){return m.get(N)?.mode},unlock(){T();let N=!1;for(let F of m.values())F.el&&(F.play(),N=!0),F.remote&&!F.an&&F.watch();!N&&M&&(M=!1,w())},level(N){return N===n?h?y(d):0:m.get(N)?.level??0},stats:N=>m.get(N)?.pc?.getStats()}}var zs=function(n,t){let s=n,r=Cr[t],o=null,a=0,l=null,c=[],h={},d=function(p,y){a=s*4+17,o=(function(E){let A=new Array(E);for(let C=0;C<E;C+=1){A[C]=new Array(E);for(let O=0;O<E;O+=1)A[C][O]=null}return A})(a),u(0,0),u(a-7,0),u(0,a-7),M(),_(),g(p,y),s>=7&&m(p),l==null&&(l=v(s,r,c)),x(l,y)},u=function(p,y){for(let E=-1;E<=7;E+=1)if(!(p+E<=-1||a<=p+E))for(let A=-1;A<=7;A+=1)y+A<=-1||a<=y+A||(0<=E&&E<=6&&(A==0||A==6)||0<=A&&A<=6&&(E==0||E==6)||2<=E&&E<=4&&2<=A&&A<=4?o[p+E][y+A]=!0:o[p+E][y+A]=!1)},f=function(){let p=0,y=0;for(let E=0;E<8;E+=1){d(!0,E);let A=Ui.getLostPoint(h);(E==0||p>A)&&(p=A,y=E)}return y},_=function(){for(let p=8;p<a-8;p+=1)o[p][6]==null&&(o[p][6]=p%2==0);for(let p=8;p<a-8;p+=1)o[6][p]==null&&(o[6][p]=p%2==0)},M=function(){let p=Ui.getPatternPosition(s);for(let y=0;y<p.length;y+=1)for(let E=0;E<p.length;E+=1){let A=p[y],C=p[E];if(o[A][C]==null)for(let O=-2;O<=2;O+=1)for(let H=-2;H<=2;H+=1)O==-2||O==2||H==-2||H==2||O==0&&H==0?o[A+O][C+H]=!0:o[A+O][C+H]=!1}},m=function(p){let y=Ui.getBCHTypeNumber(s);for(let E=0;E<18;E+=1){let A=!p&&(y>>E&1)==1;o[Math.floor(E/3)][E%3+a-8-3]=A}for(let E=0;E<18;E+=1){let A=!p&&(y>>E&1)==1;o[E%3+a-8-3][Math.floor(E/3)]=A}},g=function(p,y){let E=r<<3|y,A=Ui.getBCHTypeInfo(E);for(let C=0;C<15;C+=1){let O=!p&&(A>>C&1)==1;C<6?o[C][8]=O:C<8?o[C+1][8]=O:o[a-15+C][8]=O}for(let C=0;C<15;C+=1){let O=!p&&(A>>C&1)==1;C<8?o[8][a-C-1]=O:C<9?o[8][15-C-1+1]=O:o[8][15-C-1]=O}o[a-8][8]=!p},x=function(p,y){let E=-1,A=a-1,C=7,O=0,H=Ui.getMaskFunction(y);for(let U=a-1;U>0;U-=2)for(U==6&&(U-=1);;){for(let N=0;N<2;N+=1)if(o[A][U-N]==null){let F=!1;O<p.length&&(F=(p[O]>>>C&1)==1),H(A,U-N)&&(F=!F),o[A][U-N]=F,C-=1,C==-1&&(O+=1,C=7)}if(A+=E,A<0||a<=A){A-=E,E=-E;break}}},w=function(p,y){let E=0,A=0,C=0,O=new Array(y.length),H=new Array(y.length);for(let L=0;L<y.length;L+=1){let q=y[L].dataCount,X=y[L].totalCount-q;A=Math.max(A,q),C=Math.max(C,X),O[L]=new Array(q);for(let Ft=0;Ft<O[L].length;Ft+=1)O[L][Ft]=255&p.getBuffer()[Ft+E];E+=q;let tt=Ui.getErrorCorrectPolynomial(X),St=Pr(O[L],tt.getLength()-1).mod(tt);H[L]=new Array(tt.getLength()-1);for(let Ft=0;Ft<H[L].length;Ft+=1){let J=Ft+St.getLength()-H[L].length;H[L][Ft]=J>=0?St.getAt(J):0}}let U=0;for(let L=0;L<y.length;L+=1)U+=y[L].totalCount;let N=new Array(U),F=0;for(let L=0;L<A;L+=1)for(let q=0;q<y.length;q+=1)L<O[q].length&&(N[F]=O[q][L],F+=1);for(let L=0;L<C;L+=1)for(let q=0;q<y.length;q+=1)L<H[q].length&&(N[F]=H[q][L],F+=1);return N},v=function(p,y,E){let A=Vu.getRSBlocks(p,y),C=Wu();for(let H=0;H<E.length;H+=1){let U=E[H];C.put(U.getMode(),4),C.put(U.getLength(),Ui.getLengthInBits(U.getMode(),p)),U.write(C)}let O=0;for(let H=0;H<A.length;H+=1)O+=A[H].dataCount;if(C.getLengthInBits()>O*8)throw"code length overflow. ("+C.getLengthInBits()+">"+O*8+")";for(C.getLengthInBits()+4<=O*8&&C.put(0,4);C.getLengthInBits()%8!=0;)C.putBit(!1);for(;!(C.getLengthInBits()>=O*8||(C.put(236,8),C.getLengthInBits()>=O*8));)C.put(17,8);return w(C,A)};h.addData=function(p,y){y=y||"Byte";let E=null;switch(y){case"Numeric":E=zp(p);break;case"Alphanumeric":E=Hp(p);break;case"Byte":E=Gp(p);break;case"Kanji":E=Vp(p);break;default:throw"mode:"+y}c.push(E),l=null},h.isDark=function(p,y){if(p<0||a<=p||y<0||a<=y)throw p+","+y;return o[p][y]},h.getModuleCount=function(){return a},h.make=function(){if(s<1){let p=1;for(;p<40;p++){let y=Vu.getRSBlocks(p,r),E=Wu();for(let C=0;C<c.length;C++){let O=c[C];E.put(O.getMode(),4),E.put(O.getLength(),Ui.getLengthInBits(O.getMode(),p)),O.write(E)}let A=0;for(let C=0;C<y.length;C++)A+=y[C].dataCount;if(E.getLengthInBits()<=A*8)break}s=p}d(!1,f())},h.createTableTag=function(p,y){p=p||2,y=typeof y>"u"?p*4:y;let E="";E+='<table style="',E+=" border-width: 0px; border-style: none;",E+=" border-collapse: collapse;",E+=" padding: 0px; margin: "+y+"px;",E+='">',E+="<tbody>";for(let A=0;A<h.getModuleCount();A+=1){E+="<tr>";for(let C=0;C<h.getModuleCount();C+=1)E+='<td style="',E+=" border-width: 0px; border-style: none;",E+=" border-collapse: collapse;",E+=" padding: 0px; margin: 0px;",E+=" width: "+p+"px;",E+=" height: "+p+"px;",E+=" background-color: ",E+=h.isDark(A,C)?"#000000":"#ffffff",E+=";",E+='"/>';E+="</tr>"}return E+="</tbody>",E+="</table>",E},h.createSvgTag=function(p,y,E,A){let C={};typeof arguments[0]=="object"&&(C=arguments[0],p=C.cellSize,y=C.margin,E=C.alt,A=C.title),p=p||2,y=typeof y>"u"?p*4:y,E=typeof E=="string"?{text:E}:E||{},E.text=E.text||null,E.id=E.text?E.id||"qrcode-description":null,A=typeof A=="string"?{text:A}:A||{},A.text=A.text||null,A.id=A.text?A.id||"qrcode-title":null;let O=h.getModuleCount()*p+y*2,H,U,N,F,L="",q;for(q="l"+p+",0 0,"+p+" -"+p+",0 0,-"+p+"z ",L+='<svg version="1.1" xmlns="http://www.w3.org/2000/svg"',L+=C.scalable?"":' width="'+O+'px" height="'+O+'px"',L+=' viewBox="0 0 '+O+" "+O+'" ',L+=' preserveAspectRatio="xMinYMin meet"',L+=A.text||E.text?' role="img" aria-labelledby="'+R([A.id,E.id].join(" ").trim())+'"':"",L+=">",L+=A.text?'<title id="'+R(A.id)+'">'+R(A.text)+"</title>":"",L+=E.text?'<description id="'+R(E.id)+'">'+R(E.text)+"</description>":"",L+='<rect width="100%" height="100%" fill="white" cx="0" cy="0"/>',L+='<path d="',N=0;N<h.getModuleCount();N+=1)for(F=N*p+y,H=0;H<h.getModuleCount();H+=1)h.isDark(N,H)&&(U=H*p+y,L+="M"+U+","+F+q);return L+='" stroke="transparent" fill="black"/>',L+="</svg>",L},h.createDataURL=function(p,y){p=p||2,y=typeof y>"u"?p*4:y;let E=h.getModuleCount()*p+y*2,A=y,C=E-y;return Yp(E,E,function(O,H){if(A<=O&&O<C&&A<=H&&H<C){let U=Math.floor((O-A)/p),N=Math.floor((H-A)/p);return h.isDark(N,U)?0:1}else return 1})},h.createImgTag=function(p,y,E){p=p||2,y=typeof y>"u"?p*4:y;let A=h.getModuleCount()*p+y*2,C="";return C+="<img",C+=' src="',C+=h.createDataURL(p,y),C+='"',C+=' width="',C+=A,C+='"',C+=' height="',C+=A,C+='"',E&&(C+=' alt="',C+=R(E),C+='"'),C+="/>",C};let R=function(p){let y="";for(let E=0;E<p.length;E+=1){let A=p.charAt(E);switch(A){case"<":y+="&lt;";break;case">":y+="&gt;";break;case"&":y+="&amp;";break;case'"':y+="&quot;";break;default:y+=A;break}}return y},T=function(p){p=typeof p>"u"?2:p;let E=h.getModuleCount()*1+p*2,A=p,C=E-p,O,H,U,N,F,L={"\u2588\u2588":"\u2588","\u2588 ":"\u2580"," \u2588":"\u2584","  ":" "},q={"\u2588\u2588":"\u2580","\u2588 ":"\u2580"," \u2588":" ","  ":" "},X="";for(O=0;O<E;O+=2){for(U=Math.floor((O-A)/1),N=Math.floor((O+1-A)/1),H=0;H<E;H+=1)F="\u2588",A<=H&&H<C&&A<=O&&O<C&&h.isDark(U,Math.floor((H-A)/1))&&(F=" "),A<=H&&H<C&&A<=O+1&&O+1<C&&h.isDark(N,Math.floor((H-A)/1))?F+=" ":F+="\u2588",X+=p<1&&O+1>=C?q[F]:L[F];X+=`
`}return E%2&&p>0?X.substring(0,X.length-E-1)+Array(E+1).join("\u2580"):X.substring(0,X.length-1)};return h.createASCII=function(p,y){if(p=p||1,p<2)return T(y);p-=1,y=typeof y>"u"?p*2:y;let E=h.getModuleCount()*p+y*2,A=y,C=E-y,O,H,U,N,F=Array(p+1).join("\u2588\u2588"),L=Array(p+1).join("  "),q="",X="";for(O=0;O<E;O+=1){for(U=Math.floor((O-A)/p),X="",H=0;H<E;H+=1)N=1,A<=H&&H<C&&A<=O&&O<C&&h.isDark(U,Math.floor((H-A)/p))&&(N=0),X+=N?F:L;for(U=0;U<p;U+=1)q+=X+`
`}return q.substring(0,q.length-1)},h.renderTo2dContext=function(p,y){y=y||2;let E=h.getModuleCount();for(let A=0;A<E;A++)for(let C=0;C<E;C++)p.fillStyle=h.isDark(A,C)?"black":"white",p.fillRect(C*y,A*y,y,y)},h};zs.stringToBytes=function(n){let t=[];for(let e=0;e<n.length;e+=1){let i=n.charCodeAt(e);t.push(i&255)}return t};zs.createStringToBytes=function(n,t){let e=(function(){let s=Xp(n),r=function(){let l=s.read();if(l==-1)throw"eof";return l},o=0,a={};for(;;){let l=s.read();if(l==-1)break;let c=r(),h=r(),d=r(),u=String.fromCharCode(l<<8|c),f=h<<8|d;a[u]=f,o+=1}if(o!=t)throw o+" != "+t;return a})(),i=63;return function(s){let r=[];for(let o=0;o<s.length;o+=1){let a=s.charCodeAt(o);if(a<128)r.push(a);else{let l=e[s.charAt(o)];typeof l=="number"?(l&255)==l?r.push(l):(r.push(l>>>8),r.push(l&255)):r.push(i)}}return r}};var sn={MODE_NUMBER:1,MODE_ALPHA_NUM:2,MODE_8BIT_BYTE:4,MODE_KANJI:8},Cr={L:1,M:0,Q:3,H:2},Ni={PATTERN000:0,PATTERN001:1,PATTERN010:2,PATTERN011:3,PATTERN100:4,PATTERN101:5,PATTERN110:6,PATTERN111:7},Ui=(function(){let n=[[],[6,18],[6,22],[6,26],[6,30],[6,34],[6,22,38],[6,24,42],[6,26,46],[6,28,50],[6,30,54],[6,32,58],[6,34,62],[6,26,46,66],[6,26,48,70],[6,26,50,74],[6,30,54,78],[6,30,56,82],[6,30,58,86],[6,34,62,90],[6,28,50,72,94],[6,26,50,74,98],[6,30,54,78,102],[6,28,54,80,106],[6,32,58,84,110],[6,30,58,86,114],[6,34,62,90,118],[6,26,50,74,98,122],[6,30,54,78,102,126],[6,26,52,78,104,130],[6,30,56,82,108,134],[6,34,60,86,112,138],[6,30,58,86,114,142],[6,34,62,90,118,146],[6,30,54,78,102,126,150],[6,24,50,76,102,128,154],[6,28,54,80,106,132,158],[6,32,58,84,110,136,162],[6,26,54,82,110,138,166],[6,30,58,86,114,142,170]],t=1335,e=7973,i=21522,s={},r=function(o){let a=0;for(;o!=0;)a+=1,o>>>=1;return a};return s.getBCHTypeInfo=function(o){let a=o<<10;for(;r(a)-r(t)>=0;)a^=t<<r(a)-r(t);return(o<<10|a)^i},s.getBCHTypeNumber=function(o){let a=o<<12;for(;r(a)-r(e)>=0;)a^=e<<r(a)-r(e);return o<<12|a},s.getPatternPosition=function(o){return n[o-1]},s.getMaskFunction=function(o){switch(o){case Ni.PATTERN000:return function(a,l){return(a+l)%2==0};case Ni.PATTERN001:return function(a,l){return a%2==0};case Ni.PATTERN010:return function(a,l){return l%3==0};case Ni.PATTERN011:return function(a,l){return(a+l)%3==0};case Ni.PATTERN100:return function(a,l){return(Math.floor(a/2)+Math.floor(l/3))%2==0};case Ni.PATTERN101:return function(a,l){return a*l%2+a*l%3==0};case Ni.PATTERN110:return function(a,l){return(a*l%2+a*l%3)%2==0};case Ni.PATTERN111:return function(a,l){return(a*l%3+(a+l)%2)%2==0};default:throw"bad maskPattern:"+o}},s.getErrorCorrectPolynomial=function(o){let a=Pr([1],0);for(let l=0;l<o;l+=1)a=a.multiply(Pr([1,Fi.gexp(l)],0));return a},s.getLengthInBits=function(o,a){if(1<=a&&a<10)switch(o){case sn.MODE_NUMBER:return 10;case sn.MODE_ALPHA_NUM:return 9;case sn.MODE_8BIT_BYTE:return 8;case sn.MODE_KANJI:return 8;default:throw"mode:"+o}else if(a<27)switch(o){case sn.MODE_NUMBER:return 12;case sn.MODE_ALPHA_NUM:return 11;case sn.MODE_8BIT_BYTE:return 16;case sn.MODE_KANJI:return 10;default:throw"mode:"+o}else if(a<41)switch(o){case sn.MODE_NUMBER:return 14;case sn.MODE_ALPHA_NUM:return 13;case sn.MODE_8BIT_BYTE:return 16;case sn.MODE_KANJI:return 12;default:throw"mode:"+o}else throw"type:"+a},s.getLostPoint=function(o){let a=o.getModuleCount(),l=0;for(let d=0;d<a;d+=1)for(let u=0;u<a;u+=1){let f=0,_=o.isDark(d,u);for(let M=-1;M<=1;M+=1)if(!(d+M<0||a<=d+M))for(let m=-1;m<=1;m+=1)u+m<0||a<=u+m||M==0&&m==0||_==o.isDark(d+M,u+m)&&(f+=1);f>5&&(l+=3+f-5)}for(let d=0;d<a-1;d+=1)for(let u=0;u<a-1;u+=1){let f=0;o.isDark(d,u)&&(f+=1),o.isDark(d+1,u)&&(f+=1),o.isDark(d,u+1)&&(f+=1),o.isDark(d+1,u+1)&&(f+=1),(f==0||f==4)&&(l+=3)}for(let d=0;d<a;d+=1)for(let u=0;u<a-6;u+=1)o.isDark(d,u)&&!o.isDark(d,u+1)&&o.isDark(d,u+2)&&o.isDark(d,u+3)&&o.isDark(d,u+4)&&!o.isDark(d,u+5)&&o.isDark(d,u+6)&&(l+=40);for(let d=0;d<a;d+=1)for(let u=0;u<a-6;u+=1)o.isDark(u,d)&&!o.isDark(u+1,d)&&o.isDark(u+2,d)&&o.isDark(u+3,d)&&o.isDark(u+4,d)&&!o.isDark(u+5,d)&&o.isDark(u+6,d)&&(l+=40);let c=0;for(let d=0;d<a;d+=1)for(let u=0;u<a;u+=1)o.isDark(u,d)&&(c+=1);let h=Math.abs(100*c/a/a-50)/5;return l+=h*10,l},s})(),Fi=(function(){let n=new Array(256),t=new Array(256);for(let i=0;i<8;i+=1)n[i]=1<<i;for(let i=8;i<256;i+=1)n[i]=n[i-4]^n[i-5]^n[i-6]^n[i-8];for(let i=0;i<255;i+=1)t[n[i]]=i;let e={};return e.glog=function(i){if(i<1)throw"glog("+i+")";return t[i]},e.gexp=function(i){for(;i<0;)i+=255;for(;i>=256;)i-=255;return n[i]},e})(),Pr=function(n,t){if(typeof n.length>"u")throw n.length+"/"+t;let e=(function(){let s=0;for(;s<n.length&&n[s]==0;)s+=1;let r=new Array(n.length-s+t);for(let o=0;o<n.length-s;o+=1)r[o]=n[o+s];return r})(),i={};return i.getAt=function(s){return e[s]},i.getLength=function(){return e.length},i.multiply=function(s){let r=new Array(i.getLength()+s.getLength()-1);for(let o=0;o<i.getLength();o+=1)for(let a=0;a<s.getLength();a+=1)r[o+a]^=Fi.gexp(Fi.glog(i.getAt(o))+Fi.glog(s.getAt(a)));return Pr(r,0)},i.mod=function(s){if(i.getLength()-s.getLength()<0)return i;let r=Fi.glog(i.getAt(0))-Fi.glog(s.getAt(0)),o=new Array(i.getLength());for(let a=0;a<i.getLength();a+=1)o[a]=i.getAt(a);for(let a=0;a<s.getLength();a+=1)o[a]^=Fi.gexp(Fi.glog(s.getAt(a))+r);return Pr(o,0).mod(s)},i},Vu=(function(){let n=[[1,26,19],[1,26,16],[1,26,13],[1,26,9],[1,44,34],[1,44,28],[1,44,22],[1,44,16],[1,70,55],[1,70,44],[2,35,17],[2,35,13],[1,100,80],[2,50,32],[2,50,24],[4,25,9],[1,134,108],[2,67,43],[2,33,15,2,34,16],[2,33,11,2,34,12],[2,86,68],[4,43,27],[4,43,19],[4,43,15],[2,98,78],[4,49,31],[2,32,14,4,33,15],[4,39,13,1,40,14],[2,121,97],[2,60,38,2,61,39],[4,40,18,2,41,19],[4,40,14,2,41,15],[2,146,116],[3,58,36,2,59,37],[4,36,16,4,37,17],[4,36,12,4,37,13],[2,86,68,2,87,69],[4,69,43,1,70,44],[6,43,19,2,44,20],[6,43,15,2,44,16],[4,101,81],[1,80,50,4,81,51],[4,50,22,4,51,23],[3,36,12,8,37,13],[2,116,92,2,117,93],[6,58,36,2,59,37],[4,46,20,6,47,21],[7,42,14,4,43,15],[4,133,107],[8,59,37,1,60,38],[8,44,20,4,45,21],[12,33,11,4,34,12],[3,145,115,1,146,116],[4,64,40,5,65,41],[11,36,16,5,37,17],[11,36,12,5,37,13],[5,109,87,1,110,88],[5,65,41,5,66,42],[5,54,24,7,55,25],[11,36,12,7,37,13],[5,122,98,1,123,99],[7,73,45,3,74,46],[15,43,19,2,44,20],[3,45,15,13,46,16],[1,135,107,5,136,108],[10,74,46,1,75,47],[1,50,22,15,51,23],[2,42,14,17,43,15],[5,150,120,1,151,121],[9,69,43,4,70,44],[17,50,22,1,51,23],[2,42,14,19,43,15],[3,141,113,4,142,114],[3,70,44,11,71,45],[17,47,21,4,48,22],[9,39,13,16,40,14],[3,135,107,5,136,108],[3,67,41,13,68,42],[15,54,24,5,55,25],[15,43,15,10,44,16],[4,144,116,4,145,117],[17,68,42],[17,50,22,6,51,23],[19,46,16,6,47,17],[2,139,111,7,140,112],[17,74,46],[7,54,24,16,55,25],[34,37,13],[4,151,121,5,152,122],[4,75,47,14,76,48],[11,54,24,14,55,25],[16,45,15,14,46,16],[6,147,117,4,148,118],[6,73,45,14,74,46],[11,54,24,16,55,25],[30,46,16,2,47,17],[8,132,106,4,133,107],[8,75,47,13,76,48],[7,54,24,22,55,25],[22,45,15,13,46,16],[10,142,114,2,143,115],[19,74,46,4,75,47],[28,50,22,6,51,23],[33,46,16,4,47,17],[8,152,122,4,153,123],[22,73,45,3,74,46],[8,53,23,26,54,24],[12,45,15,28,46,16],[3,147,117,10,148,118],[3,73,45,23,74,46],[4,54,24,31,55,25],[11,45,15,31,46,16],[7,146,116,7,147,117],[21,73,45,7,74,46],[1,53,23,37,54,24],[19,45,15,26,46,16],[5,145,115,10,146,116],[19,75,47,10,76,48],[15,54,24,25,55,25],[23,45,15,25,46,16],[13,145,115,3,146,116],[2,74,46,29,75,47],[42,54,24,1,55,25],[23,45,15,28,46,16],[17,145,115],[10,74,46,23,75,47],[10,54,24,35,55,25],[19,45,15,35,46,16],[17,145,115,1,146,116],[14,74,46,21,75,47],[29,54,24,19,55,25],[11,45,15,46,46,16],[13,145,115,6,146,116],[14,74,46,23,75,47],[44,54,24,7,55,25],[59,46,16,1,47,17],[12,151,121,7,152,122],[12,75,47,26,76,48],[39,54,24,14,55,25],[22,45,15,41,46,16],[6,151,121,14,152,122],[6,75,47,34,76,48],[46,54,24,10,55,25],[2,45,15,64,46,16],[17,152,122,4,153,123],[29,74,46,14,75,47],[49,54,24,10,55,25],[24,45,15,46,46,16],[4,152,122,18,153,123],[13,74,46,32,75,47],[48,54,24,14,55,25],[42,45,15,32,46,16],[20,147,117,4,148,118],[40,75,47,7,76,48],[43,54,24,22,55,25],[10,45,15,67,46,16],[19,148,118,6,149,119],[18,75,47,31,76,48],[34,54,24,34,55,25],[20,45,15,61,46,16]],t=function(s,r){let o={};return o.totalCount=s,o.dataCount=r,o},e={},i=function(s,r){switch(r){case Cr.L:return n[(s-1)*4+0];case Cr.M:return n[(s-1)*4+1];case Cr.Q:return n[(s-1)*4+2];case Cr.H:return n[(s-1)*4+3];default:return}};return e.getRSBlocks=function(s,r){let o=i(s,r);if(typeof o>"u")throw"bad rs block @ typeNumber:"+s+"/errorCorrectionLevel:"+r;let a=o.length/3,l=[];for(let c=0;c<a;c+=1){let h=o[c*3+0],d=o[c*3+1],u=o[c*3+2];for(let f=0;f<h;f+=1)l.push(t(d,u))}return l},e})(),Wu=function(){let n=[],t=0,e={};return e.getBuffer=function(){return n},e.getAt=function(i){let s=Math.floor(i/8);return(n[s]>>>7-i%8&1)==1},e.put=function(i,s){for(let r=0;r<s;r+=1)e.putBit((i>>>s-r-1&1)==1)},e.getLengthInBits=function(){return t},e.putBit=function(i){let s=Math.floor(t/8);n.length<=s&&n.push(0),i&&(n[s]|=128>>>t%8),t+=1},e},zp=function(n){let t=sn.MODE_NUMBER,e=n,i={};i.getMode=function(){return t},i.getLength=function(o){return e.length},i.write=function(o){let a=e,l=0;for(;l+2<a.length;)o.put(s(a.substring(l,l+3)),10),l+=3;l<a.length&&(a.length-l==1?o.put(s(a.substring(l,l+1)),4):a.length-l==2&&o.put(s(a.substring(l,l+2)),7))};let s=function(o){let a=0;for(let l=0;l<o.length;l+=1)a=a*10+r(o.charAt(l));return a},r=function(o){if("0"<=o&&o<="9")return o.charCodeAt(0)-48;throw"illegal char :"+o};return i},Hp=function(n){let t=sn.MODE_ALPHA_NUM,e=n,i={};i.getMode=function(){return t},i.getLength=function(r){return e.length},i.write=function(r){let o=e,a=0;for(;a+1<o.length;)r.put(s(o.charAt(a))*45+s(o.charAt(a+1)),11),a+=2;a<o.length&&r.put(s(o.charAt(a)),6)};let s=function(r){if("0"<=r&&r<="9")return r.charCodeAt(0)-48;if("A"<=r&&r<="Z")return r.charCodeAt(0)-65+10;switch(r){case" ":return 36;case"$":return 37;case"%":return 38;case"*":return 39;case"+":return 40;case"-":return 41;case".":return 42;case"/":return 43;case":":return 44;default:throw"illegal char :"+r}};return i},Gp=function(n){let t=sn.MODE_8BIT_BYTE,e=n,i=zs.stringToBytes(n),s={};return s.getMode=function(){return t},s.getLength=function(r){return i.length},s.write=function(r){for(let o=0;o<i.length;o+=1)r.put(i[o],8)},s},Vp=function(n){let t=sn.MODE_KANJI,e=n,i=zs.stringToBytes;(function(o,a){let l=i(o);if(l.length!=2||(l[0]<<8|l[1])!=a)throw"sjis not supported."})("\u53CB",38726);let s=i(n),r={};return r.getMode=function(){return t},r.getLength=function(o){return~~(s.length/2)},r.write=function(o){let a=s,l=0;for(;l+1<a.length;){let c=(255&a[l])<<8|255&a[l+1];if(33088<=c&&c<=40956)c-=33088;else if(57408<=c&&c<=60351)c-=49472;else throw"illegal char at "+(l+1)+"/"+c;c=(c>>>8&255)*192+(c&255),o.put(c,13),l+=2}if(l<a.length)throw"illegal char at "+(l+1)},r},Xu=function(){let n=[],t={};return t.writeByte=function(e){n.push(e&255)},t.writeShort=function(e){t.writeByte(e),t.writeByte(e>>>8)},t.writeBytes=function(e,i,s){i=i||0,s=s||e.length;for(let r=0;r<s;r+=1)t.writeByte(e[r+i])},t.writeString=function(e){for(let i=0;i<e.length;i+=1)t.writeByte(e.charCodeAt(i))},t.toByteArray=function(){return n},t.toString=function(){let e="";e+="[";for(let i=0;i<n.length;i+=1)i>0&&(e+=","),e+=n[i];return e+="]",e},t},Wp=function(){let n=0,t=0,e=0,i="",s={},r=function(a){i+=String.fromCharCode(o(a&63))},o=function(a){if(a<0)throw"n:"+a;if(a<26)return 65+a;if(a<52)return 97+(a-26);if(a<62)return 48+(a-52);if(a==62)return 43;if(a==63)return 47;throw"n:"+a};return s.writeByte=function(a){for(n=n<<8|a&255,t+=8,e+=1;t>=6;)r(n>>>t-6),t-=6},s.flush=function(){if(t>0&&(r(n<<6-t),n=0,t=0),e%3!=0){let a=3-e%3;for(let l=0;l<a;l+=1)i+="="}},s.toString=function(){return i},s},Xp=function(n){let t=n,e=0,i=0,s=0,r={};r.read=function(){for(;s<8;){if(e>=t.length){if(s==0)return-1;throw"unexpected end of file./"+s}let l=t.charAt(e);if(e+=1,l=="=")return s=0,-1;if(l.match(/^\s$/))continue;i=i<<6|o(l.charCodeAt(0)),s+=6}let a=i>>>s-8&255;return s-=8,a};let o=function(a){if(65<=a&&a<=90)return a-65;if(97<=a&&a<=122)return a-97+26;if(48<=a&&a<=57)return a-48+52;if(a==43)return 62;if(a==47)return 63;throw"c:"+a};return r},qp=function(n,t){let e=n,i=t,s=new Array(n*t),r={};r.setPixel=function(c,h,d){s[h*e+c]=d},r.write=function(c){c.writeString("GIF87a"),c.writeShort(e),c.writeShort(i),c.writeByte(128),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(255),c.writeByte(255),c.writeByte(255),c.writeString(","),c.writeShort(0),c.writeShort(0),c.writeShort(e),c.writeShort(i),c.writeByte(0);let h=2,d=a(h);c.writeByte(h);let u=0;for(;d.length-u>255;)c.writeByte(255),c.writeBytes(d,u,255),u+=255;c.writeByte(d.length-u),c.writeBytes(d,u,d.length-u),c.writeByte(0),c.writeString(";")};let o=function(c){let h=c,d=0,u=0,f={};return f.write=function(_,M){if(_>>>M)throw"length over";for(;d+M>=8;)h.writeByte(255&(_<<d|u)),M-=8-d,_>>>=8-d,u=0,d=0;u=_<<d|u,d=d+M},f.flush=function(){d>0&&h.writeByte(u)},f},a=function(c){let h=1<<c,d=(1<<c)+1,u=c+1,f=l();for(let x=0;x<h;x+=1)f.add(String.fromCharCode(x));f.add(String.fromCharCode(h)),f.add(String.fromCharCode(d));let _=Xu(),M=o(_);M.write(h,u);let m=0,g=String.fromCharCode(s[m]);for(m+=1;m<s.length;){let x=String.fromCharCode(s[m]);m+=1,f.contains(g+x)?g=g+x:(M.write(f.indexOf(g),u),f.size()<4095&&(f.size()==1<<u&&(u+=1),f.add(g+x)),g=x)}return M.write(f.indexOf(g),u),M.write(d,u),M.flush(),_.toByteArray()},l=function(){let c={},h=0,d={};return d.add=function(u){if(d.contains(u))throw"dup key:"+u;c[u]=h,h+=1},d.size=function(){return h},d.indexOf=function(u){return c[u]},d.contains=function(u){return typeof c[u]<"u"},d};return r},Yp=function(n,t,e){let i=qp(n,t);for(let a=0;a<t;a+=1)for(let l=0;l<n;l+=1)i.setPixel(l,a,e(l,a));let s=Xu();i.write(s);let r=Wp(),o=s.toByteArray();for(let a=0;a<o.length;a+=1)r.writeByte(o[a]);return r.flush(),"data:image/gif;base64,"+r},qu=zs,Fv=zs.stringToBytes;var Zt=n=>document.querySelector(n),ui=n=>String(n).replace(/[&<>"']/g,t=>`&#${t.charCodeAt(0)};`),rn=n=>String(n).replace(/\d/g,t=>"\u0660\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669"[t]),sa=n=>String(n??"").replace(/[\u0000-\u001f‪-‮⁦-⁩<>]/g,"").replace(/\s+/g," ").trim().slice(0,14),we=(n,t,e="")=>`<button id="${n}" class="${e}">${t}</button>`,Lr=(n,t,e,i)=>`<fieldset class="pickone"><legend>${t}</legend><div class="seg" style="--n:${e.length}">${e.map(([s,r])=>`<button role="radio" aria-checked="${i===s}" data-set="${n}" data-v="${s}">${r}</button>`).join("")}</div></fieldset>`,Kn=(n,t)=>{let e=Zt(n);e&&e.textContent!==t&&(e.textContent=t)},hs=(n,t)=>{let e=Zt(n);e&&e._h!==t&&(e._h=t,e.innerHTML=t)},Ir={get(n){try{return localStorage.getItem(n)}catch{return null}},set(n,t){try{localStorage.setItem(n,t)}catch{}}},Bc=n=>{try{return JSON.parse(n)}catch{return null}},Ke={get:n=>Bc(Ir.get("bil:"+n)),set(n,t){Ir.set("bil:"+n,JSON.stringify(t))},del(n){try{localStorage.removeItem("bil:"+n)}catch{}}},$p=()=>{for(let n of["store:nm","shz:nm"]){let t=Ir.get(n);if(t){let e=Bc(t);return sa(typeof e=="string"?e:e===null?t:"")}}return""},ia={get(n){try{return sessionStorage.getItem("bil:"+n)}catch{return null}},set(n,t){try{sessionStorage.setItem("bil:"+n,t)}catch{}}},Oc=6048e5,Zp=6,Jp=8,Kp="https://asam42916-lgtm.github.io/store/games.json",Qp=(document.currentScript?.src.match(/v=(\w+)/)??[])[1];function Yu(n){let t={...ku,...window.GAME_CFG||{}},e=n.sfx,i=document.title,s={S:null,cfg:t,room:null,me:null,kind:"p",want:null,entered:!1,myName:$p(),opt:{...n.defaults,...Ke.get("opt")},links:0,voice:null,net:null,peers:new Map,sheet:null,backTo:null,bornAt:1/0,booted:!1,sn:cs(6)};s.S=n.fresh();let{peers:r}=s,o=()=>n.seats(s.S),a=I=>o().find($=>s.S.seats[$]?.id===I)??null,l=()=>s.me&&a(s.me),c=I=>{if(I===s.me)return!0;let $=r.get(I);return!!$&&performance.now()-$.at<17e3},h=I=>!!s.S.seats[I]&&c(s.S.seats[I].id),d=()=>s.S.h&&c(s.S.h)&&a(s.S.h)?s.S.h:s.S.seats[o().find(h)]?.id??null,u=()=>s.entered&&!!s.me&&d()===s.me&&(s.S.h===s.me||performance.now()-s.bornAt>12e3),f=new Map,_=I=>c(I)?(f.delete(I),0):(f.has(I)||f.set(I,performance.now()),performance.now()-f.get(I)),M=()=>o().every(I=>s.S.seats[I]),m=()=>[...r].filter(([I,$])=>$.in&&c(I)&&!a(I)).map(([I])=>I).sort(),g=I=>s.S.seats[I]?.nm||(I===l()?"\u0623\u0646\u062A":n.nameFor(I)),x=I=>{let $=a(I);return $?g($):r.get(I)?.nm||"\u0636\u064A\u0641"},w=I=>!s.S.seats[I]||s.S.seats[I].id!==s.me&&_(s.S.seats[I].id)>25e3,v=()=>location.origin+location.pathname,R=()=>v()+"#"+s.room,T=()=>v()+"#g-"+s.room,p=()=>s.kind==="p"&&!l()&&!y(s.me),y=I=>s.S.pm.mute.includes(I),E=I=>!y(I)&&(!!a(I)||s.S.pm.open&&s.S.pm.ok.includes(I));function A(I){u()&&(s.S={...s.S,pm:{...s.S.pm,...I,v:s.S.pm.v+1}},U(!0),St(!0))}function C(){if(!u()||!s.S.pm.open)return;let I=m(),$=Math.max(0,Jp-o().filter(bt=>s.S.seats[bt]&&!n.isBot?.(bt)).length),at=[...s.S.pm.ok.filter(bt=>I.includes(bt)&&!y(bt)),...I.filter(bt=>!s.S.pm.ok.includes(bt)&&!y(bt))].slice(0,$);at.join()!==s.S.pm.ok.join()&&A({ok:at})}let O=(I,$)=>A({mute:$?[...new Set([...s.S.pm.mute,I])].slice(-60):s.S.pm.mute.filter(at=>at!==I)});function H(){if(!s.room)return;let I=Ke.get("room:"+s.room)??{},$=(I.ids??[]).filter(at=>at.id!==s.me);$.push({id:s.me,kind:s.kind,in:s.entered}),Ke.set("room:"+s.room,{ids:$.slice(-6),S:s.S,X:n.keep?.(),t:Date.now()})}function U(I){let $=!s.booted;s.booted=!0,n.onState({local:I,boot:$}),H(),I&&F(),["end","join","invite","people"].includes(s.sheet)&&ft(s.sheet,!0),Yt(),dt()}let N=0,F=()=>{s.net&&l()&&(N=performance.now(),s.net.send("s",s.S,l(),!0))};function L(I){s.S=I,U(!0)}function q(I,$){s.S={...s.S,seats:{...s.S.seats,...I},sv:s.S.sv+1},s.S.on=s.S.on||!!$||!n.manualStart&&M(),U(!0)}function X(I,$){if(!u()||$.k!=="p"||!$.in)return;let at=a(I),bt=sa($.nm);if(at){s.S.seats[at].nm!==bt&&q({[at]:{id:I,nm:bt}});return}let jt=o().filter(Ge=>!s.S.seats[Ge]),ae=o().filter(Ge=>s.S.seats[Ge]&&s.S.seats[Ge].id!==s.me&&_(s.S.seats[Ge].id)>25e3),Te=jt.includes($.want)||ae.includes($.want)?$.want:jt[0]??ae[0];Te&&q({[Te]:{id:I,nm:bt}})}function tt(I){l()||!w(I)||(s.kind="p",s.want=I,H(),B("\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026"),St(!0),dt())}let ht=0;function St(I){let $=performance.now();!s.net||!I&&$-ht<900||(ht=$,s.net.send("p",{k:s.kind,in:s.entered,nm:s.myName,want:s.want,sn:s.sn,mic:!!s.voice?.micOn,sc:s.voice?.scope,v:n.stamp(s.S),br:s.net.brokers,pm:u()?s.S.pm:void 0,...n.hiExtra?.()},"p"))}function Ft(I,$,at){if(I==="s"){let Te=n.stamp(s.S),Ge=n.merge(s.S,$);(n.stamp(Ge)!==Te||JSON.stringify(Ge)!==JSON.stringify(s.S))&&(s.S=Ge,U(!1));return}if(I==="x"){$.to===s.me&&($.k==="app"?n.onMsg?.("x",$,at):Rt().onSignal(at,$));return}if(I!=="p")return n.onMsg?.(I,$,at);if($.bye)return r.delete(at),J();let bt=c(at),jt={k:$.k==="v"?"v":"p",in:!!$.in,nm:sa($.nm),want:$.want,mic:!!$.mic,sn:$.sn,br:Array.isArray($.br)?$.br:[],sc:$.sc==="team"?"team":"all",at:performance.now()},ae=s.entered&&jt.in&&!r.get(at)?.in&&jt.k==="v";if($.pm){let Te=n.newerPerm(s.S.pm,$.pm);Te!==s.S.pm&&Te.v!==s.S.pm.v&&(s.S={...s.S,pm:Te},U(!1))}n.onHi?.($,at),r.set(at,jt),f.delete(at),X(at,jt),C(),bt||St(!0),ae&&l()&&B((jt.nm||"\u0636\u064A\u0641")+" \u062D\u0636\u0631"),$.v!==n.stamp(s.S)&&l()&&performance.now()-N>700&&F(),J()}function J(){Yt(),dt(),["join","guest","invite","people"].includes(s.sheet)&&ft(s.sheet,!0)}let Pt=!1,Dt=()=>!!n.twoTeams?.(),Ht=I=>{let $=a(I),at=l();return!!$&&!!at&&$!==at&&$[0]===at[0]};function Rt(){return s.voice??(s.voice=Gu({me:s.me,canTalk:()=>E(s.me),ice:t.ice,send:(I,$)=>s.net.send("x",{...$,to:I},"x"),relay:(I,$,at)=>s.net.audio(I,$.map(bt=>r.get(bt)?.br??[]),at==="team"?s.me+"/t":s.me),onChange:()=>{dt(),St(!0)}})),!Pt&&Dt()&&l()&&s.voice.setScope("team"),window.__voice=s.voice,s.voice}function Yt(){if(!s.entered||!s.net)return;let I=E(s.me),$=[...m(),...l()?[]:[s.me]].sort(),at=jt=>$.indexOf(jt)>=Zp,bt=[];for(let[jt,ae]of r){if(!ae.in||!c(jt))continue;let Te=E(jt);!I&&!Te||bt.push({id:jt,sn:ae.sn,offerer:I&&(!Te||s.me<jt),talks:Te,mine:I,mate:Dt()&&Ht(jt),relayOnly:at(jt)||at(s.me)})}Rt(),Pt||s.voice.setScope(Dt()&&l()?"team":"all"),s.voice.setPeers(bt),!I&&!p()&&s.voice.micOn&&(s.voice.setMic(!1),(!l()||y(s.me))&&B("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0643"))}let ye=(I,$)=>{let[at,bt]=$.split("/");at!==s.me&&E(at)&&(!bt||Ht(at))&&s.voice?.onRelay(at,I)},Jt={NotAllowedError:"\u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627\u0646\u0639 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0633\u0645\u062D \u0644\u0647 \u0645\u0646 \u0625\u0639\u062F\u0627\u062F\u0627\u062A \u0627\u0644\u0645\u0648\u0642\u0639\u060C \u062B\u0645 \u0627\u0636\u063A\u0637 \u0627\u0644\u0632\u0631 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",NotFoundError:"\u0645\u0627 \u0644\u0642\u064A\u0646\u0627 \u0645\u0627\u064A\u0643 \u0641\u064A \u062C\u0647\u0627\u0632\u0643. \u0648\u0635\u0651\u0644 \u0633\u0645\u0627\u0639\u0629 \u0641\u064A\u0647\u0627 \u0645\u0627\u064A\u0643 \u0648\u062C\u0631\u0651\u0628.",NotReadableError:"\u0627\u0644\u0645\u0627\u064A\u0643 \u0645\u0634\u063A\u0648\u0644 \u0628\u0628\u0631\u0646\u0627\u0645\u062C \u062B\u0627\u0646\u064A. \u0627\u0642\u0641\u0644\u0647 \u0648\u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",Unsupported:"\u0647\u0630\u0627 \u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0623\u0648 \u0643\u0631\u0648\u0645."};async function oe(I){if(e.unlock(),I&&!E(s.me)&&!p()){B("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0627\u0641\u0644 \u0645\u0627\u064A\u0643\u0643");return}try{let $=I&&!s.voice?.had;await Rt().setMic(I),$&&(s.voice.had=!0,e.renew?.())}catch($){B(Jt[$.name]??"\u0645\u0627 \u0642\u062F\u0631\u0646\u0627 \u0646\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643. \u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",6e3)}dt(),St(!0)}let pe=I=>{let $=r.get(I);return!!$?.mic&&E(I)&&($.sc!=="team"||Ht(I))};setInterval(()=>{if(!s.voice||document.hidden)return;let I=($,at)=>{if(at=at<.03?0:Math.round(at*12)/12,$._l!==at)return $._l=at,$.style.setProperty("--lvl",at.toFixed(2)),!0};I(Zt("#mic"),s.voice.level(s.me));for(let $ of document.querySelectorAll("[data-id]")){let at=s.voice.level($.dataset.id);I($,at)&&$.classList.toggle("talk",at>.06)}},110);async function ut(I){let $=(Ke.get("room:"+s.room)?.ids??[]).filter(bt=>bt.kind===I||bt.kind==="p"),at=ia.get("id:"+s.room);$.sort((bt,jt)=>(jt.id===at)-(bt.id===at));for(let bt of $)if(await _t(bt.id,bt.id===at?1500:450))return bt;return null}async function _t(I,$){if(!navigator.locks)return!0;let at=performance.now()+$;do{if(await new Promise(jt=>navigator.locks.request(`${"bil"}:${s.room}:${I}`,{ifAvailable:!0},ae=>(jt(!!ae),ae?new Promise(()=>{}):null))))return!0;await new Promise(jt=>setTimeout(jt,120))}while(performance.now()<at);return!1}async function mt(I,$){s.kind=I;let at=null;if($)s.room=cs(12),s.entered=!0,s.me=cs(),history.replaceState(null,"","#"+s.room),await _t(s.me,0),s.S=$(s.me);else{at=await ut(I);let bt=Ke.get("room:"+s.room);if(bt&&Date.now()-bt.t<(n.stay??Oc)&&n.valid(bt.S))s.S=bt.S,n.restore?.(bt.X);else if(at)return Ke.del("room:"+s.room),history.replaceState(null,"",location.pathname),location.reload();at?(s.me=at.id,s.kind=at.kind,s.entered=at.in):(s.me=cs(),await _t(s.me,0))}ia.set("id:"+s.room,s.me),Nt(),document.body.classList.add("in"),n.onEnter?.($?"new":s.entered?"back":"door"),U(!1),s.entered?ft($?"invite":null):ft(s.kind==="v"?"guest":"join"),s.net=await zu(s.room,s.me,{cfg:t,onJson:Ft,onAudio:ye,onLink:bt=>{s.links=bt,bt&&s.bornAt===1/0&&(s.bornAt=performance.now()),dt(),bt&&St()}}),s.net.onUp=()=>{St(!0),F()},setInterval(()=>{St();for(let[bt,jt]of r)performance.now()-jt.at>9e4&&r.delete(bt);for(let bt of o())s.S.seats[bt]&&_(s.S.seats[bt].id);C(),J()},6e3),le()}let Nt=()=>{s.entered&&s.kind==="p"&&Ke.set("last",{room:s.room,t:Date.now()})};function wt(){let I=Zt("#nm");I&&(s.myName=sa(I.value),Ir.set("store:nm",JSON.stringify(s.myName)))}function ne(I){wt(),s.entered=!0,Nt(),e.unlock(),Rt().unlock(),ft(null),n.onEnter?.("in"),St(!0),U(!1),I&&setTimeout(()=>oe(!0),0)}addEventListener("pagehide",()=>s.net?.send("p",{bye:1},"p")),document.addEventListener("visibilitychange",()=>{document.visibilityState==="visible"&&(s.net?.kick(),setTimeout(()=>St(!0),300),le(),document.title=i)}),addEventListener("online",()=>s.net?.kick()),addEventListener("pageshow",I=>I.persisted&&s.net?.kick());let Bt=()=>{let I=location.hash.match(/^#(g-)?([2-9a-hjkmnp-z]{8,16})$/);return I&&{room:I[2],k:I[1]?"v":"p"}};addEventListener("hashchange",()=>{let I=Bt();I&&I.room!==s.room&&location.reload()});async function le(){try{await navigator.wakeLock?.request("screen")}catch{}}function Ot(){try{for(let I of Object.keys(localStorage))I.startsWith("bil:room:")&&Date.now()-(Bc(Ir.get(I))?.t??0)>Oc&&localStorage.removeItem(I)}catch{}}async function Kt(){try{let I=((await(await fetch(location.pathname,{cache:"no-store"})).text()).match(/app\.js\?v=(\w+)/)??[])[1];if(!I||I===Qp||ia.get("upd")===I||!K.includes(s.sheet))return;ia.set("upd",I),location.reload()}catch{}}let k=null,Le=()=>matchMedia("(display-mode: standalone)").matches||navigator.standalone===!0,me=()=>{let I=navigator.userAgent,$=/iPhone|iPad|iPod/.test(I)||/Macintosh/.test(I)&&navigator.maxTouchPoints>1,at=/Safari/.test(I)&&!/Chrome|Chromium|CriOS|Edg|OPR|Android/.test(I);return $?"\u0627\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0641\u064A \u0633\u0641\u0627\u0631\u064A\u060C \u0627\u0636\u063A\u0637 \u0632\u0631 \u0627\u0644\u0645\u0634\u0627\u0631\u0643\u0629\u060C \u062B\u0645 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 \u0627\u0644\u0634\u0627\u0634\u0629 \u0627\u0644\u0631\u0626\u064A\u0633\u064A\u0629\xBB.":at?"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \xAB\u0645\u0644\u0641\xBB \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0627\u062E\u062A\u0631 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 Dock\xBB.":/Firefox/.test(I)?"\u0641\u0627\u064A\u0631\u0641\u0648\u0643\u0633 \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u062A\u062D\u0645\u064A\u0644. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0643\u0631\u0648\u0645 \u0648\u0627\u0636\u063A\u0637 \u0646\u0641\u0633 \u0627\u0644\u0632\u0631.":"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \u0643\u0631\u0648\u0645 (\u0627\u0644\u0646\u0642\u0627\u0637 \u0627\u0644\u062B\u0644\u0627\u062B \u0641\u0648\u0642) \u0627\u062E\u062A\u0631 \u062A\u062B\u0628\u064A\u062A \u0627\u0644\u0635\u0641\u062D\u0629 \u0643\u062A\u0637\u0628\u064A\u0642. \u0625\u0630\u0627 \u0645\u0627 \u0644\u0642\u064A\u062A\u0647\u0627\u060C \u0641\u0627\u0644\u0644\u0639\u0628\u0629 \u0645\u062D\u0645\u0651\u0644\u0629 \u0639\u0646\u062F\u0643 \u0645\u0646 \u0642\u0628\u0644."};addEventListener("beforeinstallprompt",I=>{I.preventDefault(),k=I}),addEventListener("appinstalled",()=>{k=null,B("\u062A\u062D\u0645\u0651\u0644\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643"),s.sheet==="home"&&ft("home")});let be=[];function It(I){let $=Array.isArray(I)?I:I?.games;if(!Array.isArray($))return;let at=v().replace(/\/$/,"");be=$.map(bt=>({name:String(bt?.name??bt?.title??"").slice(0,40),url:String(bt?.url??bt?.link??"")})).filter(bt=>bt.name&&/^https?:\/\//.test(bt.url)&&bt.url.replace(/\/$/,"")!==at).slice(0,30),be.length&&s.sheet==="home"&&ft("home",!0)}let ge=()=>fetch(t.store??Kp,{cache:"no-cache"}).then(I=>I.ok?I.json():null).then(It).catch(()=>{}),qt=()=>`<label class="field"><span>\u0627\u0633\u0645\u0643 (\u0627\u062E\u062A\u064A\u0627\u0631\u064A)</span><input id="nm" maxlength="14" autocomplete="nickname" enterkeyhint="done" value="${ui(s.myName)}"></label>`,kt=I=>`<div class="teams">${n.groups().map($=>`<div>${$.h?`<h3>${$.h}</h3>`:""}${$.seats.map(at=>{let bt=s.S.seats[at],jt=!bt||I&&!h(at),ae=n.seatTag?.(at)??"";return I&&jt?`<button class="seat" data-seat="${at}" aria-pressed="${s.want===at}">${ae}${s.want===at?"\u0645\u0643\u0627\u0646\u0643":"\u0627\u062C\u0644\u0633 \u0647\u0646\u0627"}</button>`:`<div class="seat taken">${ae}<span>${bt?ui(bt.nm||(bt.id===s.me?"\u0623\u0646\u062A":"\u0644\u0627\u0639\u0628")):n.words.empty??"\u0641\u0627\u0636\u064A"}</span></div>`}).join("")}</div>`).join("")}</div>`,P=(I,$)=>`<div class="row">${we("share"+I,"\u0623\u0631\u0633\u0644",$)}${we("copy"+I,"\u0627\u0646\u0633\u062E")}${we("qr"+I,"QR","slimb")}</div>`,S={home(){let I=Ke.get("last"),$=I&&Date.now()-I.t<(n.stay??Oc)&&Ke.get("room:"+I.room)?.S,at=!1;try{at=n.valid($)&&n.resumable($)}catch{}return`<h1>${n.title[0]}${n.title[1]?` <span lang="en" dir="ltr">${n.title[1]}</span>`:""}</h1><p>${n.words.home}</p><div class="row">${we("setup","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629","main")}${at?we("resume","\u0627\u0631\u062C\u0639 \u0644\u062C\u0644\u0633\u062A\u0643"):we("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}</div><div class="row slim">${Le()?"":we("install","\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643")}${be.length?we("store","\u0623\u0644\u0639\u0627\u0628\u0646\u0627","slimb"):""}</div>`},store:()=>`<h2>\u0623\u0644\u0639\u0627\u0628\u0646\u0627</h2><div class="list">${be.map(I=>`<a class="lnk" href="${ui(I.url)}">${ui(I.name)}</a>`).join("")}${we("close","\u0631\u062C\u0648\u0639")}</div>`,setup:()=>`<h2>\u062C\u0647\u0651\u0632 \u0627\u0644\u062C\u0644\u0633\u0629</h2>${n.setup(s.opt)}${qt()}<div class="row">${we("new","\u0627\u0641\u062A\u062D \u0627\u0644\u062C\u0644\u0633\u0629","main")}${we("home","\u0631\u062C\u0648\u0639")}</div>`,install:()=>`<h2>\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643</h2><p>${me()}</p><div class="row">${we("close","\u0631\u062C\u0648\u0639","main")}</div>`,invite(){let I=!M()&&!s.S.over,$=u()&&!s.S.on&&n.canStart();return`<h2>${I?"\u0623\u0631\u0633\u0644 \u0627\u0644\u0631\u0627\u0628\u0637 \u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641 \u064A\u062D\u0636\u0631\u0648\u0646"}</h2><p class="sub">${n.ruleText(s.S)}</p>${n.showSeats?.()===!1?"":kt(!1)}
      ${I?`<div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646</b><span>${n.words.pLink()}</span>${P("P","main")}</div>`:""}
      <div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641</b><span>${n.words.gLink}</span>${P("G",I?"":"main")}</div>
      ${$?`<div class="row slim">${we("startNow",n.words.start(),"main")}</div>`:""}${s.S.on||s.backTo?`<div class="row slim">${we("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`:""}`},qr:()=>`<h2>${pt==="P"?"\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641"}</h2><p class="sub">\u064A\u0648\u062C\u0651\u0647 \u0643\u0627\u0645\u064A\u0631\u0627 \u062C\u0648\u0627\u0644\u0647 \u0639\u0644\u0649 \u0627\u0644\u0631\u0645\u0632 \u0648\u062A\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0646\u062F\u0647.</p><div class="qr">${Et(pt==="P"?R():T())}</div><div class="row">${we("close","\u0631\u062C\u0648\u0639","main")}</div>`,tips:()=>`<h2>\u0643\u064A\u0641 \u0623\u0644\u0639\u0628</h2><ol class="tips">${n.tips().map(([I,$])=>`<li><b>${I}</b> ${$}</li>`).join("")}</ol><div class="row">${we("tipsOk",s.room?"\u0641\u0647\u0645\u062A\u060C \u0646\u0644\u0639\u0628":"\u0631\u062C\u0648\u0639","main")}</div>`,join(){let I=o().some(h);return M()&&o().every(h)?`<h2>\u0627\u0644\u0645\u0642\u0627\u0639\u062F \u0645\u0643\u062A\u0645\u0644\u0629</h2><p>\u062A\u0642\u062F\u0631 \u062A\u062D\u0636\u0631 \u0643\u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646.</p>${qt()}<div class="row">${we("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}${we("mine","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629 \u062C\u062F\u064A\u062F\u0629")}</div>`:((!s.want||!o().includes(s.want)||h(s.want))&&(s.want=o().find(at=>!h(at))??null),`<h2>\u0635\u0627\u062D\u0628\u0643 \u064A\u062F\u0639\u0648\u0643 \u0644\u0644\u0639\u0628</h2>${I?`<p class="sub">${n.ruleText(s.S)}</p>`:""}${n.showSeats?.()===!1?`<p>${I?n.words.waits:"\u0627\u062F\u062E\u0644\u060C \u0648\u062A\u0628\u062F\u0623 \u0627\u0644\u0644\u0639\u0628\u0629 \u0623\u0648\u0644 \u0645\u0627 \u064A\u0643\u0648\u0646 \u0635\u0627\u062D\u0628\u0643 \u0641\u0627\u062A\u062D \u0627\u0644\u0635\u0641\u062D\u0629."}</p>`:kt(!0)}${qt()}<div class="row">${we("inMic","\u0627\u062F\u062E\u0644 \u0648\u0643\u0644\u0651\u0645\u0647\u0645","main")}${we("inQuiet","\u0627\u062F\u062E\u0644 \u0628\u062F\u0648\u0646 \u0645\u0627\u064A\u0643")}</div><div class="row slim">${we("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641")}</div>`)},guest:()=>`<h2>\u0623\u0646\u062A \u0645\u062F\u0639\u0648 \u062A\u062D\u0636\u0631 \u0627\u0644\u0644\u0639\u0628\u0629</h2><p>\u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646. ${s.S.pm.open?"\u0648\u0645\u0627\u064A\u0643\u0643 \u064A\u0634\u062A\u063A\u0644 \u0625\u0630\u0627 \u0636\u063A\u0637\u062A\u0647.":"\u0648\u0645\u0627\u064A\u0643\u0643 \u0645\u0642\u0641\u0648\u0644 \u0644\u064A\u0646 \u064A\u0641\u062A\u062D\u0647 \u0627\u0644\u0631\u0626\u064A\u0633."}</p>${qt()}<div class="row">${we("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}</div>`,people(){let I=m(),$=u(),at=!l()&&s.entered,bt=s.S.pm.mute.filter(ae=>a(ae)),jt=(ae,Te)=>`<div class="man" data-id="${ui(ae)}"><i class="ear"></i><span>${ui(Te)}${y(ae)?"\u060C \u0645\u0643\u062A\u0648\u0645":r.get(ae)?.mic&&E(ae)?"\u060C \u0645\u0627\u064A\u0643\u0647 \u0634\u063A\u0651\u0627\u0644":""}</span>${$&&ae!==s.me?`<button data-mute="${ui(ae)}">${y(ae)?"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0647":"\u0627\u0643\u062A\u0645\u0647"}</button>`:""}</div>`;return`<h2>\u0627\u0644\u062D\u0636\u0648\u0631</h2>${$?`<p class="sub">${s.S.pm.open?"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0641\u062A\u0648\u062D\u0629: \u0643\u0644 \u0636\u064A\u0641 \u064A\u0634\u063A\u0651\u0644 \u0645\u0627\u064A\u0643\u0647 \u0628\u0646\u0641\u0633\u0647.":"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0642\u0641\u0648\u0644\u0629: \u064A\u0633\u0645\u0639\u0648\u0646 \u0628\u0633."}</p><div class="row">${we("gOpen",s.S.pm.open?"\u0627\u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641","main")}${I.length&&s.S.pm.open?we("gMute",I.every(y)?"\u0627\u0641\u062A\u062D \u0644\u0644\u0643\u0644":"\u0627\u0643\u062A\u0645 \u0627\u0644\u0643\u0644"):""}</div>`:""}<div class="men">${at?jt(s.me,s.myName||"\u0623\u0646\u062A"):""}${[...I,...bt].map(ae=>jt(ae,x(ae))).join("")}${!I.length&&!at&&!bt.length?"<p>\u0645\u0627 \u062F\u062E\u0644 \u0636\u064A\u0648\u0641 \u0644\u0644\u062D\u064A\u0646.</p>":""}</div><div class="row slim">${we("invite","\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641")}${we("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},...n.sheets},K=["home","setup","join","guest","store","door"],pt="P",lt=()=>K.includes(s.sheet)||!s.room;function Et(I){let $=qu(0,"M");$.addData(I),$.make();let at=$.getModuleCount(),bt="";for(let jt=0;jt<at;jt++)for(let ae=0;ae<at;ae++)$.isDark(jt,ae)&&(bt+=`M${ae} ${jt}h1v1h-1z`);return`<svg viewBox="-3 -3 ${at+6} ${at+6}" role="img" aria-label="\u0631\u0645\u0632 QR \u0644\u0644\u0631\u0627\u0628\u0637" shape-rendering="crispEdges"><rect x="-3" y="-3" width="${at+6}" height="${at+6}" fill="#fff"/><path d="${bt}" fill="#12302b"/></svg>`}function ft(I,$){let at=Zt("#sheet"),bt=Zt("#sheetIn"),jt=I?S[I]():"";if($&&s.sheet===I){let ae=Zt("#nm"),Te=ae?.value,Ge=document.activeElement===ae&&ae,He=Ge&&ae.selectionStart;if(bt._h===jt)return;if(bt._h=jt,bt.innerHTML=jt,ae&&Zt("#nm")&&(Zt("#nm").value=Te,Ge)){Zt("#nm").focus();try{Zt("#nm").setSelectionRange(He,He)}catch{}}return n.onSheet?.(I,!0),rt()}s.sheet=I,document.body.classList.toggle("home",!!I&&lt()),at.classList.toggle("open",!!I),at.dataset.k=I??"",I&&(bt._h=jt,bt.innerHTML=jt,bt.scrollTop=0),Zt("#hud").inert=!!I&&lt(),n.onSheet?.(I,!1),rt()}function rt(){let I=document.documentElement.style;I.setProperty("--dock",(innerWidth>innerHeight?0:Zt("#dock").offsetHeight)+"px"),I.setProperty("--foe",Zt("#foe").offsetHeight+"px"),n.inset({W:innerWidth,H:innerHeight,wide:innerWidth>innerHeight,home:document.body.classList.contains("home"),sheet:s.sheet?Zt("#sheet").offsetHeight:0,sheetW:s.sheet?Zt("#sheet").offsetWidth:0,foe:Zt("#foe").offsetHeight,dock:Zt("#dock").offsetHeight,col:Zt("#hud").offsetWidth})}addEventListener("resize",()=>setTimeout(rt,30));let V=new ResizeObserver(()=>rt());V.observe(Zt("#dock")),V.observe(Zt("#foe"));let xt;function B(I,$=3200){let at=Zt("#toast");at.textContent=I,at.classList.add("show"),clearTimeout(xt),xt=setTimeout(()=>at.classList.remove("show"),$)}async function ot(I){try{await navigator.clipboard.writeText(I)}catch{let $=Object.assign(document.createElement("textarea"),{value:I});document.body.append($),$.select(),document.execCommand("copy"),$.remove()}B("\u0627\u0646\u062A\u0633\u062E \u0627\u0644\u0631\u0627\u0628\u0637")}async function st(I){if(navigator.share)try{await navigator.share({url:I})}catch($){$.name!=="AbortError"&&ot(I)}else open("https://wa.me/?text="+encodeURIComponent(I),"_blank","noopener")}let gt=null,vt=()=>{gt=s.backTo,s.backTo="invite",ft("qr")},yt={setup(){ft("setup")},home(){wt(),ft("home")},new(){wt(),Ke.set("opt",s.opt),mt("p",I=>n.create(I,s.opt,s.myName))},resume(){location.hash=Ke.get("last").room,location.reload()},mine(){history.replaceState(null,"",location.pathname),location.reload()},invite(){s.backTo=s.sheet==="people"?"people":"menu",ft("invite")},close(){let I=s.backTo==="menu"&&s.sheet==="invite"?null:s.backTo;s.backTo=s.sheet==="qr"?gt:null,ft(I)},store(){s.backTo="home",ft("store")},async install(){if(!k)return wt(),s.backTo=s.sheet,ft("install");let I=k;k=null,I.prompt(),(await I.userChoice).outcome!=="accepted"&&(k=I),s.sheet==="home"&&ft("home")},shareP:()=>st(R()),copyP:()=>ot(R()),shareG:()=>st(T()),copyG:()=>ot(T()),qrP(){pt="P",vt()},qrG(){pt="G",vt()},tips(){s.backTo=null,ft("tips")},tipsOk(){Ke.set("seen",1),ft(s.room?null:"home"),dt()},people(){s.backTo=null,ft("people")},gOpen(){A({open:!s.S.pm.open,ok:[]}),C(),ft("people",!0)},gMute(){let I=m(),$=I.every(y);A({mute:$?s.S.pm.mute.filter(at=>!I.includes(at)):[...new Set([...s.S.pm.mute,...I])].slice(-60)}),C(),ft("people",!0)},startNow(){n.start?n.start():q({},!0)},inMic:()=>ne(!0),inQuiet:()=>ne(!1),asGuest(){s.kind="v",ne(!1)},...n.act};Zt("#sheet").addEventListener("click",I=>{let $=I.target.closest("button");if(!(!$||$.disabled)){if(e.unlock(),s.voice?.unlock(),$.dataset.set){let at=$.dataset.v;return s.opt={...s.opt,[$.dataset.set]:typeof n.defaults[$.dataset.set]=="number"?+at:at},ft("setup",!0)}if($.dataset.seat)return s.want=$.dataset.seat,ft("join",!0);if($.dataset.mute)return O($.dataset.mute,!y($.dataset.mute)),C(),ft("people",!0);n.onClick?.($)||yt[$.id]?.()}}),Zt("#sheet").addEventListener("keydown",I=>{I.key==="Enter"&&I.target.id==="nm"&&(I.preventDefault(),I.target.blur())}),Zt("#mic").onclick=()=>oe(!s.voice?.micOn),Zt("#crowd").onclick=()=>{s.backTo=null,ft("people")},Zt("#hear").onclick=()=>{s.voice?.unlock(),dt()};let Vt=()=>{s.backTo=null,ft(s.sheet==="menu"?null:!s.S.on&&l()?"invite":"menu")};Zt("#menu").onclick=()=>n.onMenu?.()||Vt();let $t=Zt("#scope");$t&&($t.onclick=()=>{Pt=!0,Rt().setScope(s.voice.scope==="team"?"all":"team"),B(s.voice.scope==="team"?"\u0635\u0648\u062A\u0643 \u0627\u0644\u062D\u064A\u0646 \u064A\u0648\u0635\u0644 \u0644\u0634\u0631\u064A\u0643\u0643 \u0641\u0642\u0637":"\u0627\u0644\u062D\u064A\u0646 \u064A\u0633\u0645\u0639\u0643 \u0627\u0644\u0643\u0644\u060C \u0648\u0645\u0639\u0647\u0645 \u0627\u0644\u0636\u064A\u0648\u0641"),dt(),St(!0)}),Zt("#sit").onclick=()=>{let I=Zt("#sit").dataset.k;I&&tt(I)};function dt(){if(!s.room)return;let I=l(),$=s.entered&&!I,at=s.voice,bt=!!at?.micOn,jt=Zt("#mic"),ae=s.entered&&E(s.me);jt.classList.toggle("on",bt),jt.setAttribute("aria-pressed",bt),jt.hidden=!!$&&!ae,Kn("#micLabel",bt?"\u0627\u0644\u0645\u0627\u064A\u0643 \u0634\u063A\u0651\u0627\u0644":I&&y(s.me)?"\u0645\u0627\u064A\u0643\u0643 \u0645\u0643\u062A\u0648\u0645":"\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643");let Te=m().length+($?1:0);if(Zt("#crowd").hidden=!Te,hs("#crowd",`<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="8" r="4"/><path d="M4.5 20c.8-4 3.700-6 7.500-6s6.700 2 7.500 6"/></svg><span>${rn(Te)}</span>`),Zt("#crowd").setAttribute("aria-label",`\u0627\u0644\u062D\u0636\u0648\u0631 ${rn(Te)}`),$t){let Ze=at?at.scope==="team":Dt();$t.hidden=!(Dt()&&I),$t.classList.toggle("all",!Ze),Kn("#scope",Ze?"\u064A\u0633\u0645\u0639\u0643: \u0634\u0631\u064A\u0643\u0643":"\u064A\u0633\u0645\u0639\u0643: \u0627\u0644\u0643\u0644")}let Ge=at?[...at.links].filter(([Ze])=>bt||r.get(Ze)?.mic).map(([,Ze])=>Ze.mode):[];Kn("#voice",at?.blocked?"":Ge.includes("relay")?"\u0627\u0644\u0635\u0648\u062A \u0639\u0628\u0631 \u062E\u0627\u062F\u0645 \u0648\u0633\u064A\u0637 (\u062A\u0623\u062E\u064A\u0631 \u0628\u0633\u064A\u0637)":""),Zt("#hear").hidden=!at?.blocked;let He=$&&s.S.on&&!n.isOver?.()?o().find(w):null,ie=Zt("#vacant");ie.hidden=!He||s.kind==="p",He&&(Kn("#vacantText",s.S.seats[He]?`${g(He)} \u063A\u0627\u064A\u0628`:n.words.vacant??"\u0641\u064A\u0647 \u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A"),Zt("#sit").dataset.k=He),n.hud(),document.hidden&&document.body.classList.contains("mine")&&(document.title="\u062F\u0648\u0631\u0643: "+i)}let Wt=(I,$="")=>{let at=s.S.seats[I];if(!at)return'<span class="chip empty">\u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A</span>';let bt=at.id===s.me?s.voice?.micOn:pe(at.id);return`<span class="chip ${h(I)?"":"away"} ${bt?"mic":""} ${$}" data-id="${ui(at.id)}"><i class="ear"></i><span>${ui(g(I))}</span></span>`};function he(){Ot();let I=Bt();I?(s.room=I.room,mt(I.k)):ft("home"),document.body.classList.add("ready"),Kt(),ge(),document.fonts?.ready.then(rt)}return Object.assign(s,{seatsNow:o,seatOf:a,mySeat:l,alive:c,present:h,boss:d,amBoss:u,goneFor:_,freeSeat:w,full:M,guests:m,nameOf:g,personName:x,speaks:E,muted:y,mute:O,setPerm:A,changed:U,commit:L,setSeats:q,takeSeat:tt,publish:F,hi:St,onJson:Ft,refresh:J,mic:oe,audible:pe,sameTeam:Ht,show:ft,insets:rt,toast:B,hud:dt,chip:Wt,seatList:kt,ACT:yt,start:he,store:Ke,send:(I,$,at)=>s.net?.send(I,$,at??I),tell:(I,$)=>s.net?.send("x",{...$,k:"app",to:I},"x"),pLink:R,gLink:T,TITLE:i,isEntry:lt})}var Rf=0,bh=1,Cf=2;var bo=1,Pf=2,ur=3,Ki=0,nn=1,gn=2,bs=0,fr=1,wh=2,Th=3,Eh=4,If=5;var ws=100,Lf=101,Df=102,Nf=103,Uf=104,Ff=200,Of=201,Bf=202,kf=203,Ah=204,Rh=205,zf=206,Hf=207,Gf=208,Vf=209,Wf=210,Xf=211,qf=212,Yf=213,$f=214,Pa=0,Ia=1,La=2,nr=3,Da=4,Na=5,Ua=6,Fa=7,ul=0,Zf=1,Jf=2,si=0,Ch=1,Ph=2,Ih=3,Lh=4,Dh=5,Nh=6,wo=7;var Uh=300,Ts=301,dr=302,fl=303,dl=304,ir=1e3,jn=1001,Oa=1002,ze=1003,Kf=1004;var To=1005;var dn=1006,pl=1007;var Ti=1008;var _n=1009,Fh=1010,Oh=1011,pr=1012,ml=1013,Xn=1014,On=1015,qn=1016,gl=1017,_l=1018,Es=1020,Bh=35902,kh=35899,zh=1021,Hh=1022,Yn=1023,yi=1026,Ei=1027,xl=1028,yl=1029,Qi=1030,vl=1031;var Ml=1033,Eo=33776,Ao=33777,Ro=33778,Co=33779,Sl=35840,bl=35841,wl=35842,Tl=35843,El=36196,Al=37492,Rl=37496,Cl=37488,Pl=37489,Po=37490,Il=37491,Ll=37808,Dl=37809,Nl=37810,Ul=37811,Fl=37812,Ol=37813,Bl=37814,kl=37815,zl=37816,Hl=37817,Gl=37818,Vl=37819,Wl=37820,Xl=37821,ql=36492,Yl=36494,$l=36495,Zl=36283,Jl=36284,Io=36285,Kl=36286;var Gr=2300,Ba=2301,Ra=2302,hh=2303,uh=2400,fh=2401,dh=2402;var Qf=3200;var Lo=0,jf=1,Ai="",fn="srgb",Vr="srgb-linear",Wr="linear",Pe="srgb";var Ca=7680;var td=519,ed=512,nd=513,id=514,Gh=515,sd=516,rd=517,Vh=518,Wh=519,od=35044;var Xh="300 es",Nn=2e3,sr=2001;function jp(n){for(let t=n.length-1;t>=0;--t)if(n[t]>=65535)return!0;return!1}function tm(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function Xr(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function ad(){let n=Xr("canvas");return n.style.display="block",n}var $u={},rr=null;function qh(...n){let t="THREE."+n.shift();rr?rr("log",t,...n):console.log(t,...n)}function ld(n){let t=n[0];if(typeof t=="string"&&t.startsWith("TSL:")){let e=n[1];e&&e.isStackTrace?n[0]+=" "+e.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function ee(...n){n=ld(n);let t="THREE."+n.shift();if(rr)rr("warn",t,...n);else{let e=n[0];e&&e.isStackTrace?console.warn(e.getError(t)):console.warn(t,...n)}}function se(...n){n=ld(n);let t="THREE."+n.shift();if(rr)rr("error",t,...n);else{let e=n[0];e&&e.isStackTrace?console.error(e.getError(t)):console.error(t,...n)}}function ms(...n){let t=n.join(" ");t in $u||($u[t]=!0,ee(...n))}function cd(n,t,e){return new Promise(function(i,s){function r(){switch(n.clientWaitSync(t,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:s();break;case n.TIMEOUT_EXPIRED:setTimeout(r,e);break;default:i()}}setTimeout(r,e)})}var hd={[Pa]:Pa,[La]:Ua,[Da]:Da,[nr]:Na,[Ia]:Ia,[Ua]:La,[Fa]:Fa,[Na]:nr},ei=class{addEventListener(t,e){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[t]===void 0&&(i[t]=[]),i[t].indexOf(e)===-1&&i[t].push(e)}hasEventListener(t,e){let i=this._listeners;return i===void 0?!1:i[t]!==void 0&&i[t].indexOf(e)!==-1}removeEventListener(t,e){let i=this._listeners;if(i===void 0)return;let s=i[t];if(s!==void 0){let r=s.indexOf(e);r!==-1&&s.splice(r,1)}}dispatchEvent(t){let e=this._listeners;if(e===void 0)return;let i=e[t.type];if(i!==void 0){t.target=this;let s=i.slice(0);for(let r=0,o=s.length;r<o;r++)s[r].call(this,t);t.target=null}}},on=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var kc=Math.PI/180,ka=180/Math.PI;function mr(){let n=Math.random()*4294967295|0,t=Math.random()*4294967295|0,e=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(on[n&255]+on[n>>8&255]+on[n>>16&255]+on[n>>24&255]+"-"+on[t&255]+on[t>>8&255]+"-"+on[t>>16&15|64]+on[t>>24&255]+"-"+on[e&63|128]+on[e>>8&255]+"-"+on[e>>16&255]+on[e>>24&255]+on[i&255]+on[i>>8&255]+on[i>>16&255]+on[i>>24&255]).toLowerCase()}function xe(n,t,e){return Math.max(t,Math.min(e,n))}function em(n,t){return(n%t+t)%t}function zc(n,t,e){return(1-e)*n+e*t}function ud(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function Yh(n){switch(n.constructor){case Uint32Array:return 4294967295;case Uint16Array:return 65535;case Uint8Array:case Uint8ClampedArray:return 255;case Int32Array:return 2147483647;case Int16Array:return 32767;case Int8Array:return 127;default:return}}function nm(n,t){if(t.constructor===Float32Array)return n;let e=Yh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.max(n/e,-1)}function im(n,t){if(t.constructor===Float32Array)return n;let e=Yh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.round(n*e)}var jh=class jh{constructor(t=0,e=0){this.x=t,this.y=e}get width(){return this.x}set width(t){this.x=t}get height(){return this.y}set height(t){this.y=t}set(t,e){return this.x=t,this.y=e,this}setScalar(t){return this.x=t,this.y=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;default:throw new Error("THREE.Vector2: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;default:throw new Error("THREE.Vector2: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y)}copy(t){return this.x=t.x,this.y=t.y,this}add(t){return this.x+=t.x,this.y+=t.y,this}addScalar(t){return this.x+=t,this.y+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this}subScalar(t){return this.x-=t,this.y-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this}multiply(t){return this.x*=t.x,this.y*=t.y,this}multiplyScalar(t){return this.x*=t,this.y*=t,this}divide(t){return this.x/=t.x,this.y/=t.y,this}divideScalar(t){return this.multiplyScalar(1/t)}applyMatrix3(t){let e=this.x,i=this.y,s=t.elements;return this.x=s[0]*e+s[3]*i+s[6],this.y=s[1]*e+s[4]*i+s[7],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this}clamp(t,e){return this.x=xe(this.x,t.x,e.x),this.y=xe(this.y,t.y,e.y),this}clampScalar(t,e){return this.x=xe(this.x,t,e),this.y=xe(this.y,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(xe(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(t){return this.x*t.x+this.y*t.y}cross(t){return this.x*t.y-this.y*t.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(xe(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y;return e*e+i*i}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this}equals(t){return t.x===this.x&&t.y===this.y}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this}rotateAround(t,e){let i=Math.cos(e),s=Math.sin(e),r=this.x-t.x,o=this.y-t.y;return this.x=r*i-o*s+t.x,this.y=r*s+o*i+t.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}};jh.prototype.isVector2=!0;var Mt=jh,mn=class{constructor(t=0,e=0,i=0,s=1){this.isQuaternion=!0,this._x=t,this._y=e,this._z=i,this._w=s}static slerpFlat(t,e,i,s,r,o,a){let l=i[s+0],c=i[s+1],h=i[s+2],d=i[s+3],u=r[o+0],f=r[o+1],_=r[o+2],M=r[o+3];if(d!==M||l!==u||c!==f||h!==_){let m=l*u+c*f+h*_+d*M;m<0&&(u=-u,f=-f,_=-_,M=-M,m=-m);let g=1-a;if(m<.9995){let x=Math.acos(m),w=Math.sin(x);g=Math.sin(g*x)/w,a=Math.sin(a*x)/w,l=l*g+u*a,c=c*g+f*a,h=h*g+_*a,d=d*g+M*a}else{l=l*g+u*a,c=c*g+f*a,h=h*g+_*a,d=d*g+M*a;let x=1/Math.sqrt(l*l+c*c+h*h+d*d);l*=x,c*=x,h*=x,d*=x}}t[e]=l,t[e+1]=c,t[e+2]=h,t[e+3]=d}static multiplyQuaternionsFlat(t,e,i,s,r,o){let a=i[s],l=i[s+1],c=i[s+2],h=i[s+3],d=r[o],u=r[o+1],f=r[o+2],_=r[o+3];return t[e]=a*_+h*d+l*f-c*u,t[e+1]=l*_+h*u+c*d-a*f,t[e+2]=c*_+h*f+a*u-l*d,t[e+3]=h*_-a*d-l*u-c*f,t}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get w(){return this._w}set w(t){this._w=t,this._onChangeCallback()}set(t,e,i,s){return this._x=t,this._y=e,this._z=i,this._w=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(t){return this._x=t.x,this._y=t.y,this._z=t.z,this._w=t.w,this._onChangeCallback(),this}setFromEuler(t,e=!0){let i=t._x,s=t._y,r=t._z,o=t._order,a=Math.cos,l=Math.sin,c=a(i/2),h=a(s/2),d=a(r/2),u=l(i/2),f=l(s/2),_=l(r/2);switch(o){case"XYZ":this._x=u*h*d+c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d-u*f*_;break;case"YXZ":this._x=u*h*d+c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d+u*f*_;break;case"ZXY":this._x=u*h*d-c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d-u*f*_;break;case"ZYX":this._x=u*h*d-c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d+u*f*_;break;case"YZX":this._x=u*h*d+c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d-u*f*_;break;case"XZY":this._x=u*h*d-c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d+u*f*_;break;default:ee("Quaternion: .setFromEuler() encountered an unknown order: "+o)}return e===!0&&this._onChangeCallback(),this}setFromAxisAngle(t,e){let i=e/2,s=Math.sin(i);return this._x=t.x*s,this._y=t.y*s,this._z=t.z*s,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(t){let e=t.elements,i=e[0],s=e[4],r=e[8],o=e[1],a=e[5],l=e[9],c=e[2],h=e[6],d=e[10],u=i+a+d;if(u>0){let f=.5/Math.sqrt(u+1);this._w=.25/f,this._x=(h-l)*f,this._y=(r-c)*f,this._z=(o-s)*f}else if(i>a&&i>d){let f=2*Math.sqrt(1+i-a-d);this._w=(h-l)/f,this._x=.25*f,this._y=(s+o)/f,this._z=(r+c)/f}else if(a>d){let f=2*Math.sqrt(1+a-i-d);this._w=(r-c)/f,this._x=(s+o)/f,this._y=.25*f,this._z=(l+h)/f}else{let f=2*Math.sqrt(1+d-i-a);this._w=(o-s)/f,this._x=(r+c)/f,this._y=(l+h)/f,this._z=.25*f}return this._onChangeCallback(),this}setFromUnitVectors(t,e){let i=t.dot(e)+1;return i<1e-8?(i=0,Math.abs(t.x)>Math.abs(t.z)?(this._x=-t.y,this._y=t.x,this._z=0,this._w=i):(this._x=0,this._y=-t.z,this._z=t.y,this._w=i)):(this._x=t.y*e.z-t.z*e.y,this._y=t.z*e.x-t.x*e.z,this._z=t.x*e.y-t.y*e.x,this._w=i),this.normalize()}angleTo(t){return 2*Math.acos(Math.abs(xe(this.dot(t),-1,1)))}rotateTowards(t,e){let i=this.angleTo(t);if(i===0)return this;let s=Math.min(1,e/i);return this.slerp(t,s),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(t){return this._x*t._x+this._y*t._y+this._z*t._z+this._w*t._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let t=this.length();return t===0?(this._x=0,this._y=0,this._z=0,this._w=1):(t=1/t,this._x=this._x*t,this._y=this._y*t,this._z=this._z*t,this._w=this._w*t),this._onChangeCallback(),this}multiply(t){return this.multiplyQuaternions(this,t)}premultiply(t){return this.multiplyQuaternions(t,this)}multiplyQuaternions(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=e._x,l=e._y,c=e._z,h=e._w;return this._x=i*h+o*a+s*c-r*l,this._y=s*h+o*l+r*a-i*c,this._z=r*h+o*c+i*l-s*a,this._w=o*h-i*a-s*l-r*c,this._onChangeCallback(),this}slerp(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=this.dot(t);a<0&&(i=-i,s=-s,r=-r,o=-o,a=-a);let l=1-e;if(a<.9995){let c=Math.acos(a),h=Math.sin(c);l=Math.sin(l*c)/h,e=Math.sin(e*c)/h,this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this._onChangeCallback()}else this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this.normalize();return this}slerpQuaternions(t,e,i){return this.copy(t).slerp(e,i)}random(){let t=2*Math.PI*Math.random(),e=2*Math.PI*Math.random(),i=Math.random(),s=Math.sqrt(1-i),r=Math.sqrt(i);return this.set(s*Math.sin(t),s*Math.cos(t),r*Math.sin(e),r*Math.cos(e))}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._w===this._w}fromArray(t,e=0){return this._x=t[e],this._y=t[e+1],this._z=t[e+2],this._w=t[e+3],this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._w,t}fromBufferAttribute(t,e){return this._x=t.getX(e),this._y=t.getY(e),this._z=t.getZ(e),this._w=t.getW(e),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},tu=class tu{constructor(t=0,e=0,i=0){this.x=t,this.y=e,this.z=i}set(t,e,i){return i===void 0&&(i=this.z),this.x=t,this.y=e,this.z=i,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;default:throw new Error("THREE.Vector3: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("THREE.Vector3: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this}multiplyVectors(t,e){return this.x=t.x*e.x,this.y=t.y*e.y,this.z=t.z*e.z,this}applyEuler(t){return this.applyQuaternion(Zu.setFromEuler(t))}applyAxisAngle(t,e){return this.applyQuaternion(Zu.setFromAxisAngle(t,e))}applyMatrix3(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[3]*i+r[6]*s,this.y=r[1]*e+r[4]*i+r[7]*s,this.z=r[2]*e+r[5]*i+r[8]*s,this}applyNormalMatrix(t){return this.applyMatrix3(t).normalize()}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=t.elements,o=1/(r[3]*e+r[7]*i+r[11]*s+r[15]);return this.x=(r[0]*e+r[4]*i+r[8]*s+r[12])*o,this.y=(r[1]*e+r[5]*i+r[9]*s+r[13])*o,this.z=(r[2]*e+r[6]*i+r[10]*s+r[14])*o,this}applyQuaternion(t){let e=this.x,i=this.y,s=this.z,r=t.x,o=t.y,a=t.z,l=t.w,c=2*(o*s-a*i),h=2*(a*e-r*s),d=2*(r*i-o*e);return this.x=e+l*c+o*d-a*h,this.y=i+l*h+a*c-r*d,this.z=s+l*d+r*h-o*c,this}project(t){return this.applyMatrix4(t.matrixWorldInverse).applyMatrix4(t.projectionMatrix)}unproject(t){return this.applyMatrix4(t.projectionMatrixInverse).applyMatrix4(t.matrixWorld)}transformDirection(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[4]*i+r[8]*s,this.y=r[1]*e+r[5]*i+r[9]*s,this.z=r[2]*e+r[6]*i+r[10]*s,this.normalize()}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this}divideScalar(t){return this.multiplyScalar(1/t)}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this}clamp(t,e){return this.x=xe(this.x,t.x,e.x),this.y=xe(this.y,t.y,e.y),this.z=xe(this.z,t.z,e.z),this}clampScalar(t,e){return this.x=xe(this.x,t,e),this.y=xe(this.y,t,e),this.z=xe(this.z,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(xe(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this}cross(t){return this.crossVectors(this,t)}crossVectors(t,e){let i=t.x,s=t.y,r=t.z,o=e.x,a=e.y,l=e.z;return this.x=s*l-r*a,this.y=r*o-i*l,this.z=i*a-s*o,this}projectOnVector(t){let e=t.lengthSq();if(e===0)return this.set(0,0,0);let i=t.dot(this)/e;return this.copy(t).multiplyScalar(i)}projectOnPlane(t){return Hc.copy(this).projectOnVector(t),this.sub(Hc)}reflect(t){return this.sub(Hc.copy(t).multiplyScalar(2*this.dot(t)))}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(xe(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y,s=this.z-t.z;return e*e+i*i+s*s}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)+Math.abs(this.z-t.z)}setFromSpherical(t){return this.setFromSphericalCoords(t.radius,t.phi,t.theta)}setFromSphericalCoords(t,e,i){let s=Math.sin(e)*t;return this.x=s*Math.sin(i),this.y=Math.cos(e)*t,this.z=s*Math.cos(i),this}setFromCylindrical(t){return this.setFromCylindricalCoords(t.radius,t.theta,t.y)}setFromCylindricalCoords(t,e,i){return this.x=t*Math.sin(e),this.y=i,this.z=t*Math.cos(e),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this}setFromMatrixScale(t){let e=this.setFromMatrixColumn(t,0).length(),i=this.setFromMatrixColumn(t,1).length(),s=this.setFromMatrixColumn(t,2).length();return this.x=e,this.y=i,this.z=s,this}setFromMatrixColumn(t,e){return this.fromArray(t.elements,e*4)}setFromMatrix3Column(t,e){return this.fromArray(t.elements,e*3)}setFromEuler(t){return this.x=t._x,this.y=t._y,this.z=t._z,this}setFromColor(t){return this.x=t.r,this.y=t.g,this.z=t.b,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let t=Math.random()*Math.PI*2,e=Math.random()*2-1,i=Math.sqrt(1-e*e);return this.x=i*Math.cos(t),this.y=e,this.z=i*Math.sin(t),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}};tu.prototype.isVector3=!0;var Y=tu,Hc=new Y,Zu=new mn,eu=class eu{constructor(t,e,i,s,r,o,a,l,c){this.elements=[1,0,0,0,1,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c)}set(t,e,i,s,r,o,a,l,c){let h=this.elements;return h[0]=t,h[1]=s,h[2]=a,h[3]=e,h[4]=r,h[5]=l,h[6]=i,h[7]=o,h[8]=c,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],this}extractBasis(t,e,i){return t.setFromMatrix3Column(this,0),e.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(t){let e=t.elements;return this.set(e[0],e[4],e[8],e[1],e[5],e[9],e[2],e[6],e[10]),this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[3],l=i[6],c=i[1],h=i[4],d=i[7],u=i[2],f=i[5],_=i[8],M=s[0],m=s[3],g=s[6],x=s[1],w=s[4],v=s[7],R=s[2],T=s[5],p=s[8];return r[0]=o*M+a*x+l*R,r[3]=o*m+a*w+l*T,r[6]=o*g+a*v+l*p,r[1]=c*M+h*x+d*R,r[4]=c*m+h*w+d*T,r[7]=c*g+h*v+d*p,r[2]=u*M+f*x+_*R,r[5]=u*m+f*w+_*T,r[8]=u*g+f*v+_*p,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[3]*=t,e[6]*=t,e[1]*=t,e[4]*=t,e[7]*=t,e[2]*=t,e[5]*=t,e[8]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8];return e*o*h-e*a*c-i*r*h+i*a*l+s*r*c-s*o*l}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],d=h*o-a*c,u=a*l-h*r,f=c*r-o*l,_=e*d+i*u+s*f;if(_===0)return this.set(0,0,0,0,0,0,0,0,0);let M=1/_;return t[0]=d*M,t[1]=(s*c-h*i)*M,t[2]=(a*i-s*o)*M,t[3]=u*M,t[4]=(h*e-s*l)*M,t[5]=(s*r-a*e)*M,t[6]=f*M,t[7]=(i*l-c*e)*M,t[8]=(o*e-i*r)*M,this}transpose(){let t,e=this.elements;return t=e[1],e[1]=e[3],e[3]=t,t=e[2],e[2]=e[6],e[6]=t,t=e[5],e[5]=e[7],e[7]=t,this}getNormalMatrix(t){return this.setFromMatrix4(t).invert().transpose()}transposeIntoArray(t){let e=this.elements;return t[0]=e[0],t[1]=e[3],t[2]=e[6],t[3]=e[1],t[4]=e[4],t[5]=e[7],t[6]=e[2],t[7]=e[5],t[8]=e[8],this}setUvTransform(t,e,i,s,r,o,a){let l=Math.cos(r),c=Math.sin(r);return this.set(i*l,i*c,-i*(l*o+c*a)+o+t,-s*c,s*l,-s*(-c*o+l*a)+a+e,0,0,1),this}scale(t,e){return ms("Matrix3: .scale() is deprecated. Use .makeScale() instead."),this.premultiply(Gc.makeScale(t,e)),this}rotate(t){return ms("Matrix3: .rotate() is deprecated. Use .makeRotation() instead."),this.premultiply(Gc.makeRotation(-t)),this}translate(t,e){return ms("Matrix3: .translate() is deprecated. Use .makeTranslation() instead."),this.premultiply(Gc.makeTranslation(t,e)),this}makeTranslation(t,e){return t.isVector2?this.set(1,0,t.x,0,1,t.y,0,0,1):this.set(1,0,t,0,1,e,0,0,1),this}makeRotation(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,i,e,0,0,0,1),this}makeScale(t,e){return this.set(t,0,0,0,e,0,0,0,1),this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<9;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<9;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t}clone(){return new this.constructor().fromArray(this.elements)}};eu.prototype.isMatrix3=!0;var ce=eu,Gc=new ce,Ju=new ce().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),Ku=new ce().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function sm(){let n={enabled:!0,workingColorSpace:Vr,spaces:{},convert:function(s,r,o){return this.enabled===!1||r===o||!r||!o||(this.spaces[r].transfer===Pe&&(s.r=xi(s.r),s.g=xi(s.g),s.b=xi(s.b)),this.spaces[r].primaries!==this.spaces[o].primaries&&(s.applyMatrix3(this.spaces[r].toXYZ),s.applyMatrix3(this.spaces[o].fromXYZ)),this.spaces[o].transfer===Pe&&(s.r=er(s.r),s.g=er(s.g),s.b=er(s.b))),s},workingToColorSpace:function(s,r){return this.convert(s,this.workingColorSpace,r)},colorSpaceToWorking:function(s,r){return this.convert(s,r,this.workingColorSpace)},getPrimaries:function(s){return this.spaces[s].primaries},getTransfer:function(s){return s===Ai?Wr:this.spaces[s].transfer},getToneMappingMode:function(s){return this.spaces[s].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(s,r=this.workingColorSpace){return s.fromArray(this.spaces[r].luminanceCoefficients)},define:function(s){Object.assign(this.spaces,s)},_getMatrix:function(s,r,o){return s.copy(this.spaces[o].fromXYZ).multiply(this.spaces[r].toXYZ)},_getDrawingBufferColorSpace:function(s){return this.spaces[s].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(s=this.workingColorSpace){return this.spaces[s].workingColorSpaceConfig.unpackColorSpace}},t=[.64,.33,.3,.6,.15,.06],e=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[Vr]:{primaries:t,whitePoint:i,transfer:Wr,toXYZ:Ju,fromXYZ:Ku,luminanceCoefficients:e,workingColorSpaceConfig:{unpackColorSpace:fn},outputColorSpaceConfig:{drawingBufferColorSpace:fn}},[fn]:{primaries:t,whitePoint:i,transfer:Pe,toXYZ:Ju,fromXYZ:Ku,luminanceCoefficients:e,outputColorSpaceConfig:{drawingBufferColorSpace:fn}}}),n}var ve=sm();function xi(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function er(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var Hs,za=class{static getDataURL(t,e="image/png"){if(/^data:/i.test(t.src)||typeof HTMLCanvasElement>"u")return t.src;let i;if(t instanceof HTMLCanvasElement)i=t;else{Hs===void 0&&(Hs=Xr("canvas")),Hs.width=t.width,Hs.height=t.height;let s=Hs.getContext("2d");t instanceof ImageData?s.putImageData(t,0,0):s.drawImage(t,0,0,t.width,t.height),i=Hs}return i.toDataURL(e)}static sRGBToLinear(t){if(typeof HTMLImageElement<"u"&&t instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&t instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&t instanceof ImageBitmap){let e=Xr("canvas");e.width=t.width,e.height=t.height;let i=e.getContext("2d");i.drawImage(t,0,0,t.width,t.height);let s=i.getImageData(0,0,t.width,t.height),r=s.data;for(let o=0;o<r.length;o++)r[o]=xi(r[o]/255)*255;return i.putImageData(s,0,0),e}else if(t.data){let e=t.data.slice(0);for(let i=0;i<e.length;i++)e instanceof Uint8Array||e instanceof Uint8ClampedArray?e[i]=Math.floor(xi(e[i]/255)*255):e[i]=xi(e[i]);return{data:e,width:t.width,height:t.height}}else return ee("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),t}},rm=0,gs=class{constructor(t=null){this.isTextureSource=!0,Object.defineProperty(this,"id",{value:rm++}),this.uuid=mr(),this.data=t,this.dataReady=!0,this.version=0}getSize(t){let e=this.data;return typeof HTMLVideoElement<"u"&&e instanceof HTMLVideoElement?t.set(e.videoWidth,e.videoHeight,0):typeof VideoFrame<"u"&&e instanceof VideoFrame?t.set(e.displayWidth,e.displayHeight,0):e!==null?t.set(e.width||0,e.height||0,e.depth||0):t.set(0,0,0),t}set needsUpdate(t){t===!0&&this.version++}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.images[this.uuid]!==void 0)return t.images[this.uuid];let i={uuid:this.uuid,url:""},s=this.data;if(s!==null){let r;if(Array.isArray(s)){r=[];for(let o=0,a=s.length;o<a;o++)s[o].isDataTexture?r.push(Vc(s[o].image)):r.push(Vc(s[o]))}else r=Vc(s);i.url=r}return e||(t.images[this.uuid]=i),i}};function Vc(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?za.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(ee("Texture: Unable to serialize Texture."),{})}var om=0,Wc=new Y,cn=class n extends ei{constructor(t=n.DEFAULT_IMAGE,e=n.DEFAULT_MAPPING,i=jn,s=jn,r=dn,o=Ti,a=Yn,l=_n,c=n.DEFAULT_ANISOTROPY,h=Ai){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:om++}),this.uuid=mr(),this.name="",this.source=new gs(t),this.mipmaps=[],this.mapping=e,this.channel=0,this.wrapS=i,this.wrapT=s,this.magFilter=r,this.minFilter=o,this.anisotropy=c,this.format=a,this.internalFormat=null,this.type=l,this.offset=new Mt(0,0),this.repeat=new Mt(1,1),this.center=new Mt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new ce,this.generateMipmaps=!0,this.mipmapsAutoUpdate=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=h,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(t&&t.depth&&t.depth>1),this.pmremVersion=0,this.isPMREMTexture=!1,this.normalized=!1}get width(){return this.source.getSize(Wc).x}get height(){return this.source.getSize(Wc).y}get depth(){return this.source.getSize(Wc).z}get image(){return this.source.data}set image(t){this.source.data=t}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(t){return this.name=t.name,this.source=t.source,this.mipmaps=t.mipmaps.slice(0),this.mapping=t.mapping,this.channel=t.channel,this.wrapS=t.wrapS,this.wrapT=t.wrapT,this.magFilter=t.magFilter,this.minFilter=t.minFilter,this.anisotropy=t.anisotropy,this.format=t.format,this.internalFormat=t.internalFormat,this.type=t.type,this.normalized=t.normalized,this.offset.copy(t.offset),this.repeat.copy(t.repeat),this.center.copy(t.center),this.rotation=t.rotation,this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrix.copy(t.matrix),this.generateMipmaps=t.generateMipmaps,this.mipmapsAutoUpdate=t.mipmapsAutoUpdate,this.premultiplyAlpha=t.premultiplyAlpha,this.flipY=t.flipY,this.unpackAlignment=t.unpackAlignment,this.colorSpace=t.colorSpace,this.renderTarget=t.renderTarget,this.isRenderTargetTexture=t.isRenderTargetTexture,this.isPMREMTexture=t.isPMREMTexture,this.isArrayTexture=t.isArrayTexture,this.userData=JSON.parse(JSON.stringify(t.userData)),this.needsUpdate=!0,this}setValues(t){for(let e in t){let i=t[e];if(i===void 0){ee(`Texture.setValues(): parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){ee(`Texture.setValues(): property '${e}' does not exist.`);continue}s&&i&&s.isVector2&&i.isVector2||s&&i&&s.isVector3&&i.isVector3||s&&i&&s.isMatrix3&&i.isMatrix3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.textures[this.uuid]!==void 0)return t.textures[this.uuid];let i={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(t).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,mipmapsAutoUpdate:this.mipmapsAutoUpdate,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),e||(t.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(t){if(this.mapping!==Uh)return t;if(t.applyMatrix3(this.matrix),t.x<0||t.x>1)switch(this.wrapS){case ir:t.x=t.x-Math.floor(t.x);break;case jn:t.x=t.x<0?0:1;break;case Oa:Math.abs(Math.floor(t.x)%2)===1?t.x=Math.ceil(t.x)-t.x:t.x=t.x-Math.floor(t.x);break}if(t.y<0||t.y>1)switch(this.wrapT){case ir:t.y=t.y-Math.floor(t.y);break;case jn:t.y=t.y<0?0:1;break;case Oa:Math.abs(Math.floor(t.y)%2)===1?t.y=Math.ceil(t.y)-t.y:t.y=t.y-Math.floor(t.y);break}return this.flipY&&(t.y=1-t.y),t}set needsUpdate(t){t===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(t){t===!0&&this.pmremVersion++}};cn.DEFAULT_IMAGE=null;cn.DEFAULT_MAPPING=Uh;cn.DEFAULT_ANISOTROPY=1;var nu=class nu{constructor(t=0,e=0,i=0,s=1){this.x=t,this.y=e,this.z=i,this.w=s}get width(){return this.z}set width(t){this.z=t}get height(){return this.w}set height(t){this.w=t}set(t,e,i,s){return this.x=t,this.y=e,this.z=i,this.w=s,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this.w=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setW(t){return this.w=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;case 3:this.w=e;break;default:throw new Error("THREE.Vector4: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("THREE.Vector4: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this.w=t.w!==void 0?t.w:1,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this.w+=t.w,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this.w+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this.w=t.w+e.w,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this.w+=t.w*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this.w-=t.w,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this.w-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this.w=t.w-e.w,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this.w*=t.w,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this.w*=t,this}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=this.w,o=t.elements;return this.x=o[0]*e+o[4]*i+o[8]*s+o[12]*r,this.y=o[1]*e+o[5]*i+o[9]*s+o[13]*r,this.z=o[2]*e+o[6]*i+o[10]*s+o[14]*r,this.w=o[3]*e+o[7]*i+o[11]*s+o[15]*r,this}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this.w/=t.w,this}divideScalar(t){return this.multiplyScalar(1/t)}setAxisAngleFromQuaternion(t){this.w=2*Math.acos(t.w);let e=Math.sqrt(1-t.w*t.w);return e<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=t.x/e,this.y=t.y/e,this.z=t.z/e),this}setAxisAngleFromRotationMatrix(t){let e,i,s,r,l=t.elements,c=l[0],h=l[4],d=l[8],u=l[1],f=l[5],_=l[9],M=l[2],m=l[6],g=l[10];if(Math.abs(h-u)<.01&&Math.abs(d-M)<.01&&Math.abs(_-m)<.01){if(Math.abs(h+u)<.1&&Math.abs(d+M)<.1&&Math.abs(_+m)<.1&&Math.abs(c+f+g-3)<.1)return this.set(1,0,0,0),this;e=Math.PI;let w=(c+1)/2,v=(f+1)/2,R=(g+1)/2,T=(h+u)/4,p=(d+M)/4,y=(_+m)/4;return w>v&&w>R?w<.01?(i=0,s=.707106781,r=.707106781):(i=Math.sqrt(w),s=T/i,r=p/i):v>R?v<.01?(i=.707106781,s=0,r=.707106781):(s=Math.sqrt(v),i=T/s,r=y/s):R<.01?(i=.707106781,s=.707106781,r=0):(r=Math.sqrt(R),i=p/r,s=y/r),this.set(i,s,r,e),this}let x=Math.sqrt((m-_)*(m-_)+(d-M)*(d-M)+(u-h)*(u-h));return Math.abs(x)<.001&&(x=1),this.x=(m-_)/x,this.y=(d-M)/x,this.z=(u-h)/x,this.w=Math.acos((c+f+g-1)/2),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this.w=e[15],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this.w=Math.min(this.w,t.w),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this.w=Math.max(this.w,t.w),this}clamp(t,e){return this.x=xe(this.x,t.x,e.x),this.y=xe(this.y,t.y,e.y),this.z=xe(this.z,t.z,e.z),this.w=xe(this.w,t.w,e.w),this}clampScalar(t,e){return this.x=xe(this.x,t,e),this.y=xe(this.y,t,e),this.z=xe(this.z,t,e),this.w=xe(this.w,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(xe(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z+this.w*t.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this.w+=(t.w-this.w)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this.w=t.w+(e.w-t.w)*i,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z&&t.w===this.w}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this.w=t[e+3],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t[e+3]=this.w,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this.w=t.getW(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}};nu.prototype.isVector4=!0;var Fe=nu,Ha=class extends ei{constructor(t=1,e=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:dn,depthBuffer:!0,stencilBuffer:!1,resolveColorBuffer:!0,resolveDepthBuffer:!0,resolveStencilBuffer:!0,storeMultisampledColorBuffer:!0,storeMultisampledDepthBuffer:!0,storeMultisampledStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1,useArrayDepthTexture:!1},i),this.isRenderTarget=!0,this.width=t,this.height=e,this.depth=i.depth,this.scissor=new Fe(0,0,t,e),this.scissorTest=!1,this.viewport=new Fe(0,0,t,e),this.textures=[];let s=i.count;for(let r=0;r<s;r++)this.textures[r]=new cn({width:t,height:e,depth:i.depth}),this.textures[r].isRenderTargetTexture=!0,this.textures[r].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveColorBuffer=i.resolveColorBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.storeMultisampledColorBuffer=i.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=i.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=i.storeMultisampledStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview,this.useArrayDepthTexture=i.useArrayDepthTexture}_setTextureOptions(t={}){let e={minFilter:dn,generateMipmaps:!1,flipY:!1,internalFormat:null};t.mapping!==void 0&&(e.mapping=t.mapping),t.wrapS!==void 0&&(e.wrapS=t.wrapS),t.wrapT!==void 0&&(e.wrapT=t.wrapT),t.wrapR!==void 0&&(e.wrapR=t.wrapR),t.magFilter!==void 0&&(e.magFilter=t.magFilter),t.minFilter!==void 0&&(e.minFilter=t.minFilter),t.format!==void 0&&(e.format=t.format),t.type!==void 0&&(e.type=t.type),t.anisotropy!==void 0&&(e.anisotropy=t.anisotropy),t.colorSpace!==void 0&&(e.colorSpace=t.colorSpace),t.flipY!==void 0&&(e.flipY=t.flipY),t.generateMipmaps!==void 0&&(e.generateMipmaps=t.generateMipmaps),t.mipmapsAutoUpdate!==void 0&&(e.mipmapsAutoUpdate=t.mipmapsAutoUpdate),t.internalFormat!==void 0&&(e.internalFormat=t.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(e)}get texture(){return this.textures[0]}set texture(t){this.textures[0]=t}set depthTexture(t){this._depthTexture!==null&&this._depthTexture.renderTarget===this&&(this._depthTexture.renderTarget=null),t!==null&&t.renderTarget===null&&(t.renderTarget=this),this._depthTexture=t}get depthTexture(){return this._depthTexture}setSize(t,e,i=1){if(this.width!==t||this.height!==e||this.depth!==i){this.width=t,this.height=e,this.depth=i;for(let s=0,r=this.textures.length;s<r;s++)this.textures[s].image.width=t,this.textures[s].image.height=e,this.textures[s].image.depth=i,this.textures[s].isData3DTexture!==!0&&(this.textures[s].isArrayTexture=this.textures[s].image.depth>1);this.dispose()}this.viewport.set(0,0,t,e),this.scissor.set(0,0,t,e)}clone(){return new this.constructor().copy(this)}copy(t){this.width=t.width,this.height=t.height,this.depth=t.depth,this.scissor.copy(t.scissor),this.scissorTest=t.scissorTest,this.viewport.copy(t.viewport),this.textures.length=0;for(let e=0,i=t.textures.length;e<i;e++){this.textures[e]=t.textures[e].clone(),this.textures[e].isRenderTargetTexture=!0,this.textures[e].renderTarget=this;let s=Object.assign({},t.textures[e].image);this.textures[e].source=new gs(s)}if(this.depthBuffer=t.depthBuffer,this.stencilBuffer=t.stencilBuffer,this.resolveColorBuffer=t.resolveColorBuffer,this.resolveDepthBuffer=t.resolveDepthBuffer,this.resolveStencilBuffer=t.resolveStencilBuffer,this.storeMultisampledColorBuffer=t.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=t.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=t.storeMultisampledStencilBuffer,t.depthTexture!==null)if(t.depthTexture.renderTarget===t){let e=t.depthTexture.clone();e.renderTarget=null,this.depthTexture=e}else this.depthTexture=t.depthTexture;else this.depthTexture=null;return this.samples=t.samples,this.multiview=t.multiview,this.useArrayDepthTexture=t.useArrayDepthTexture,this}dispose(){this.dispatchEvent({type:"dispose"})}},wn=class extends Ha{constructor(t=1,e=1,i={}){super(t,e,i),this.isWebGLRenderTarget=!0}},qr=class extends cn{constructor(t=null,e=1,i=1,s=1){super(null),this.isDataArrayTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=ze,this.minFilter=ze,this.wrapR=jn,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}addLayerUpdate(t){this.layerUpdates.add(t)}clearLayerUpdates(){this.layerUpdates.clear()}};var Ga=class extends cn{constructor(t=null,e=1,i=1,s=1){super(null),this.isData3DTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=ze,this.minFilter=ze,this.wrapR=jn,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}};var hl=class hl{constructor(t,e,i,s,r,o,a,l,c,h,d,u,f,_,M,m){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c,h,d,u,f,_,M,m)}set(t,e,i,s,r,o,a,l,c,h,d,u,f,_,M,m){let g=this.elements;return g[0]=t,g[4]=e,g[8]=i,g[12]=s,g[1]=r,g[5]=o,g[9]=a,g[13]=l,g[2]=c,g[6]=h,g[10]=d,g[14]=u,g[3]=f,g[7]=_,g[11]=M,g[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new hl().fromArray(this.elements)}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],e[9]=i[9],e[10]=i[10],e[11]=i[11],e[12]=i[12],e[13]=i[13],e[14]=i[14],e[15]=i[15],this}copyPosition(t){let e=this.elements,i=t.elements;return e[12]=i[12],e[13]=i[13],e[14]=i[14],this}setFromMatrix3(t){let e=t.elements;return this.set(e[0],e[3],e[6],0,e[1],e[4],e[7],0,e[2],e[5],e[8],0,0,0,0,1),this}extractBasis(t,e,i){return this.determinantAffine()===0?(t.set(1,0,0),e.set(0,1,0),i.set(0,0,1),this):(t.setFromMatrixColumn(this,0),e.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(t,e,i){return this.set(t.x,e.x,i.x,0,t.y,e.y,i.y,0,t.z,e.z,i.z,0,0,0,0,1),this}extractRotation(t){if(t.determinantAffine()===0)return this.identity();let e=this.elements,i=t.elements,s=1/Gs.setFromMatrixColumn(t,0).length(),r=1/Gs.setFromMatrixColumn(t,1).length(),o=1/Gs.setFromMatrixColumn(t,2).length();return e[0]=i[0]*s,e[1]=i[1]*s,e[2]=i[2]*s,e[3]=0,e[4]=i[4]*r,e[5]=i[5]*r,e[6]=i[6]*r,e[7]=0,e[8]=i[8]*o,e[9]=i[9]*o,e[10]=i[10]*o,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromEuler(t){let e=this.elements,i=t.x,s=t.y,r=t.z,o=Math.cos(i),a=Math.sin(i),l=Math.cos(s),c=Math.sin(s),h=Math.cos(r),d=Math.sin(r);if(t.order==="XYZ"){let u=o*h,f=o*d,_=a*h,M=a*d;e[0]=l*h,e[4]=-l*d,e[8]=c,e[1]=f+_*c,e[5]=u-M*c,e[9]=-a*l,e[2]=M-u*c,e[6]=_+f*c,e[10]=o*l}else if(t.order==="YXZ"){let u=l*h,f=l*d,_=c*h,M=c*d;e[0]=u+M*a,e[4]=_*a-f,e[8]=o*c,e[1]=o*d,e[5]=o*h,e[9]=-a,e[2]=f*a-_,e[6]=M+u*a,e[10]=o*l}else if(t.order==="ZXY"){let u=l*h,f=l*d,_=c*h,M=c*d;e[0]=u-M*a,e[4]=-o*d,e[8]=_+f*a,e[1]=f+_*a,e[5]=o*h,e[9]=M-u*a,e[2]=-o*c,e[6]=a,e[10]=o*l}else if(t.order==="ZYX"){let u=o*h,f=o*d,_=a*h,M=a*d;e[0]=l*h,e[4]=_*c-f,e[8]=u*c+M,e[1]=l*d,e[5]=M*c+u,e[9]=f*c-_,e[2]=-c,e[6]=a*l,e[10]=o*l}else if(t.order==="YZX"){let u=o*l,f=o*c,_=a*l,M=a*c;e[0]=l*h,e[4]=M-u*d,e[8]=_*d+f,e[1]=d,e[5]=o*h,e[9]=-a*h,e[2]=-c*h,e[6]=f*d+_,e[10]=u-M*d}else if(t.order==="XZY"){let u=o*l,f=o*c,_=a*l,M=a*c;e[0]=l*h,e[4]=-d,e[8]=c*h,e[1]=u*d+M,e[5]=o*h,e[9]=f*d-_,e[2]=_*d-f,e[6]=a*h,e[10]=M*d+u}return e[3]=0,e[7]=0,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromQuaternion(t){return this.compose(am,t,lm)}lookAt(t,e,i){let s=this.elements;return Mn.subVectors(t,e),Mn.lengthSq()===0&&(Mn.z=1),Mn.normalize(),Oi.crossVectors(i,Mn),Oi.lengthSq()===0&&(Math.abs(i.z)===1?Mn.x+=1e-4:Mn.z+=1e-4,Mn.normalize(),Oi.crossVectors(i,Mn)),Oi.normalize(),ra.crossVectors(Mn,Oi),s[0]=Oi.x,s[4]=ra.x,s[8]=Mn.x,s[1]=Oi.y,s[5]=ra.y,s[9]=Mn.y,s[2]=Oi.z,s[6]=ra.z,s[10]=Mn.z,this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[4],l=i[8],c=i[12],h=i[1],d=i[5],u=i[9],f=i[13],_=i[2],M=i[6],m=i[10],g=i[14],x=i[3],w=i[7],v=i[11],R=i[15],T=s[0],p=s[4],y=s[8],E=s[12],A=s[1],C=s[5],O=s[9],H=s[13],U=s[2],N=s[6],F=s[10],L=s[14],q=s[3],X=s[7],tt=s[11],ht=s[15];return r[0]=o*T+a*A+l*U+c*q,r[4]=o*p+a*C+l*N+c*X,r[8]=o*y+a*O+l*F+c*tt,r[12]=o*E+a*H+l*L+c*ht,r[1]=h*T+d*A+u*U+f*q,r[5]=h*p+d*C+u*N+f*X,r[9]=h*y+d*O+u*F+f*tt,r[13]=h*E+d*H+u*L+f*ht,r[2]=_*T+M*A+m*U+g*q,r[6]=_*p+M*C+m*N+g*X,r[10]=_*y+M*O+m*F+g*tt,r[14]=_*E+M*H+m*L+g*ht,r[3]=x*T+w*A+v*U+R*q,r[7]=x*p+w*C+v*N+R*X,r[11]=x*y+w*O+v*F+R*tt,r[15]=x*E+w*H+v*L+R*ht,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[4]*=t,e[8]*=t,e[12]*=t,e[1]*=t,e[5]*=t,e[9]*=t,e[13]*=t,e[2]*=t,e[6]*=t,e[10]*=t,e[14]*=t,e[3]*=t,e[7]*=t,e[11]*=t,e[15]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[12],o=t[1],a=t[5],l=t[9],c=t[13],h=t[2],d=t[6],u=t[10],f=t[14],_=t[3],M=t[7],m=t[11],g=t[15],x=l*f-c*u,w=a*f-c*d,v=a*u-l*d,R=o*f-c*h,T=o*u-l*h,p=o*d-a*h;return e*(M*x-m*w+g*v)-i*(_*x-m*R+g*T)+s*(_*w-M*R+g*p)-r*(_*v-M*T+m*p)}determinantAffine(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[1],o=t[5],a=t[9],l=t[2],c=t[6],h=t[10];return e*(o*h-a*c)-i*(r*h-a*l)+s*(r*c-o*l)}transpose(){let t=this.elements,e;return e=t[1],t[1]=t[4],t[4]=e,e=t[2],t[2]=t[8],t[8]=e,e=t[6],t[6]=t[9],t[9]=e,e=t[3],t[3]=t[12],t[12]=e,e=t[7],t[7]=t[13],t[13]=e,e=t[11],t[11]=t[14],t[14]=e,this}setPosition(t,e,i){let s=this.elements;return t.isVector3?(s[12]=t.x,s[13]=t.y,s[14]=t.z):(s[12]=t,s[13]=e,s[14]=i),this}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],d=t[9],u=t[10],f=t[11],_=t[12],M=t[13],m=t[14],g=t[15],x=e*a-i*o,w=e*l-s*o,v=e*c-r*o,R=i*l-s*a,T=i*c-r*a,p=s*c-r*l,y=h*M-d*_,E=h*m-u*_,A=h*g-f*_,C=d*m-u*M,O=d*g-f*M,H=u*g-f*m,U=x*H-w*O+v*C+R*A-T*E+p*y;if(U===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let N=1/U;return t[0]=(a*H-l*O+c*C)*N,t[1]=(s*O-i*H-r*C)*N,t[2]=(M*p-m*T+g*R)*N,t[3]=(u*T-d*p-f*R)*N,t[4]=(l*A-o*H-c*E)*N,t[5]=(e*H-s*A+r*E)*N,t[6]=(m*v-_*p-g*w)*N,t[7]=(h*p-u*v+f*w)*N,t[8]=(o*O-a*A+c*y)*N,t[9]=(i*A-e*O-r*y)*N,t[10]=(_*T-M*v+g*x)*N,t[11]=(d*v-h*T-f*x)*N,t[12]=(a*E-o*C-l*y)*N,t[13]=(e*C-i*E+s*y)*N,t[14]=(M*w-_*R-m*x)*N,t[15]=(h*R-d*w+u*x)*N,this}scale(t){let e=this.elements,i=t.x,s=t.y,r=t.z;return e[0]*=i,e[4]*=s,e[8]*=r,e[1]*=i,e[5]*=s,e[9]*=r,e[2]*=i,e[6]*=s,e[10]*=r,e[3]*=i,e[7]*=s,e[11]*=r,this}getMaxScaleOnAxis(){let t=this.elements,e=t[0]*t[0]+t[1]*t[1]+t[2]*t[2],i=t[4]*t[4]+t[5]*t[5]+t[6]*t[6],s=t[8]*t[8]+t[9]*t[9]+t[10]*t[10];return Math.sqrt(Math.max(e,i,s))}makeTranslation(t,e,i){return t.isVector3?this.set(1,0,0,t.x,0,1,0,t.y,0,0,1,t.z,0,0,0,1):this.set(1,0,0,t,0,1,0,e,0,0,1,i,0,0,0,1),this}makeRotationX(t){let e=Math.cos(t),i=Math.sin(t);return this.set(1,0,0,0,0,e,-i,0,0,i,e,0,0,0,0,1),this}makeRotationY(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,0,i,0,0,1,0,0,-i,0,e,0,0,0,0,1),this}makeRotationZ(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,0,i,e,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(t,e){let i=Math.cos(e),s=Math.sin(e),r=1-i,o=t.x,a=t.y,l=t.z,c=r*o,h=r*a;return this.set(c*o+i,c*a-s*l,c*l+s*a,0,c*a+s*l,h*a+i,h*l-s*o,0,c*l-s*a,h*l+s*o,r*l*l+i,0,0,0,0,1),this}makeScale(t,e,i){return this.set(t,0,0,0,0,e,0,0,0,0,i,0,0,0,0,1),this}makeShear(t,e,i,s,r,o){return this.set(1,i,r,0,t,1,o,0,e,s,1,0,0,0,0,1),this}compose(t,e,i){let s=this.elements,r=e._x,o=e._y,a=e._z,l=e._w,c=r+r,h=o+o,d=a+a,u=r*c,f=r*h,_=r*d,M=o*h,m=o*d,g=a*d,x=l*c,w=l*h,v=l*d,R=i.x,T=i.y,p=i.z;return s[0]=(1-(M+g))*R,s[1]=(f+v)*R,s[2]=(_-w)*R,s[3]=0,s[4]=(f-v)*T,s[5]=(1-(u+g))*T,s[6]=(m+x)*T,s[7]=0,s[8]=(_+w)*p,s[9]=(m-x)*p,s[10]=(1-(u+M))*p,s[11]=0,s[12]=t.x,s[13]=t.y,s[14]=t.z,s[15]=1,this}decompose(t,e,i){let s=this.elements;t.x=s[12],t.y=s[13],t.z=s[14];let r=this.determinantAffine();if(r===0)return i.set(1,1,1),e.identity(),this;let o=Gs.set(s[0],s[1],s[2]).length(),a=Gs.set(s[4],s[5],s[6]).length(),l=Gs.set(s[8],s[9],s[10]).length();r<0&&(o=-o),zn.copy(this);let c=1/o,h=1/a,d=1/l;return zn.elements[0]*=c,zn.elements[1]*=c,zn.elements[2]*=c,zn.elements[4]*=h,zn.elements[5]*=h,zn.elements[6]*=h,zn.elements[8]*=d,zn.elements[9]*=d,zn.elements[10]*=d,e.setFromRotationMatrix(zn),i.x=o,i.y=a,i.z=l,this}makePerspective(t,e,i,s,r,o,a=Nn,l=!1){let c=this.elements,h=2*r/(e-t),d=2*r/(i-s),u=(e+t)/(e-t),f=(i+s)/(i-s),_,M;if(l)_=r/(o-r),M=o*r/(o-r);else if(a===Nn)_=-(o+r)/(o-r),M=-2*o*r/(o-r);else if(a===sr)_=-o/(o-r),M=-o*r/(o-r);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=u,c[12]=0,c[1]=0,c[5]=d,c[9]=f,c[13]=0,c[2]=0,c[6]=0,c[10]=_,c[14]=M,c[3]=0,c[7]=0,c[11]=-1,c[15]=0,this}makeOrthographic(t,e,i,s,r,o,a=Nn,l=!1){let c=this.elements,h=2/(e-t),d=2/(i-s),u=-(e+t)/(e-t),f=-(i+s)/(i-s),_,M;if(l)_=1/(o-r),M=o/(o-r);else if(a===Nn)_=-2/(o-r),M=-(o+r)/(o-r);else if(a===sr)_=-1/(o-r),M=-r/(o-r);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=0,c[12]=u,c[1]=0,c[5]=d,c[9]=0,c[13]=f,c[2]=0,c[6]=0,c[10]=_,c[14]=M,c[3]=0,c[7]=0,c[11]=0,c[15]=1,this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<16;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<16;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t[e+9]=i[9],t[e+10]=i[10],t[e+11]=i[11],t[e+12]=i[12],t[e+13]=i[13],t[e+14]=i[14],t[e+15]=i[15],t}};hl.prototype.isMatrix4=!0;var Ie=hl,Gs=new Y,zn=new Ie,am=new Y(0,0,0),lm=new Y(1,1,1),Oi=new Y,ra=new Y,Mn=new Y,Qu=new Ie,ju=new mn,Un=class n{constructor(t=0,e=0,i=0,s=n.DEFAULT_ORDER){this.isEuler=!0,this._x=t,this._y=e,this._z=i,this._order=s}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get order(){return this._order}set order(t){this._order=t,this._onChangeCallback()}set(t,e,i,s=this._order){return this._x=t,this._y=e,this._z=i,this._order=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(t){return this._x=t._x,this._y=t._y,this._z=t._z,this._order=t._order,this._onChangeCallback(),this}setFromRotationMatrix(t,e=this._order,i=!0){let s=t.elements,r=s[0],o=s[4],a=s[8],l=s[1],c=s[5],h=s[9],d=s[2],u=s[6],f=s[10];switch(e){case"XYZ":this._y=Math.asin(xe(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-h,f),this._z=Math.atan2(-o,r)):(this._x=Math.atan2(u,c),this._z=0);break;case"YXZ":this._x=Math.asin(-xe(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(a,f),this._z=Math.atan2(l,c)):(this._y=Math.atan2(-d,r),this._z=0);break;case"ZXY":this._x=Math.asin(xe(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(-d,f),this._z=Math.atan2(-o,c)):(this._y=0,this._z=Math.atan2(l,r));break;case"ZYX":this._y=Math.asin(-xe(d,-1,1)),Math.abs(d)<.9999999?(this._x=Math.atan2(u,f),this._z=Math.atan2(l,r)):(this._x=0,this._z=Math.atan2(-o,c));break;case"YZX":this._z=Math.asin(xe(l,-1,1)),Math.abs(l)<.9999999?(this._x=Math.atan2(-h,c),this._y=Math.atan2(-d,r)):(this._x=0,this._y=Math.atan2(a,f));break;case"XZY":this._z=Math.asin(-xe(o,-1,1)),Math.abs(o)<.9999999?(this._x=Math.atan2(u,c),this._y=Math.atan2(a,r)):(this._x=Math.atan2(-h,f),this._y=0);break;default:ee("Euler: .setFromRotationMatrix() encountered an unknown order: "+e)}return this._order=e,i===!0&&this._onChangeCallback(),this}setFromQuaternion(t,e,i){return Qu.makeRotationFromQuaternion(t),this.setFromRotationMatrix(Qu,e,i)}setFromVector3(t,e=this._order){return this.set(t.x,t.y,t.z,e)}reorder(t){return ju.setFromEuler(this),this.setFromQuaternion(ju,t)}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._order===this._order}fromArray(t){return this._x=t[0],this._y=t[1],this._z=t[2],t[3]!==void 0&&(this._order=t[3]),this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._order,t}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};Un.DEFAULT_ORDER="XYZ";var or=class{constructor(){this.mask=1}set(t){this.mask=(1<<t|0)>>>0}enable(t){this.mask|=1<<t|0}enableAll(){this.mask=-1}toggle(t){this.mask^=1<<t|0}disable(t){this.mask&=~(1<<t|0)}disableAll(){this.mask=0}test(t){return(this.mask&t.mask)!==0}isEnabled(t){return(this.mask&(1<<t|0))!==0}},cm=0,tf=new Y,Vs=new mn,fi=new Ie,oa=new Y,Dr=new Y,hm=new Y,um=new mn,ef=new Y(1,0,0),nf=new Y(0,1,0),sf=new Y(0,0,1),rf={type:"added"},fm={type:"removed"},Ws={type:"childadded",child:null},Xc={type:"childremoved",child:null},qe=class n extends ei{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:cm++}),this.uuid=mr(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let t=new Y,e=new Un,i=new mn,s=new Y(1,1,1);function r(){i.setFromEuler(e,!1)}function o(){e.setFromQuaternion(i,void 0,!1)}e._onChange(r),i._onChange(o),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:t},rotation:{configurable:!0,enumerable:!0,value:e},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:s},modelViewMatrix:{value:new Ie},normalMatrix:{value:new ce}}),this.matrix=new Ie,this.matrixWorld=new Ie,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new or,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(t){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(t),this.matrix.decompose(this.position,this.quaternion,this.scale),this.pivot!==null&&this.position.copy(this.pivot).applyMatrix4(this.matrix).sub(this.pivot)}applyQuaternion(t){return this.quaternion.premultiply(t),this}setRotationFromAxisAngle(t,e){this.quaternion.setFromAxisAngle(t,e)}setRotationFromEuler(t){this.quaternion.setFromEuler(t,!0)}setRotationFromMatrix(t){this.quaternion.setFromRotationMatrix(t)}setRotationFromQuaternion(t){this.quaternion.copy(t)}rotateOnAxis(t,e){return Vs.setFromAxisAngle(t,e),this.quaternion.multiply(Vs),this}rotateOnWorldAxis(t,e){return Vs.setFromAxisAngle(t,e),this.quaternion.premultiply(Vs),this}rotateX(t){return this.rotateOnAxis(ef,t)}rotateY(t){return this.rotateOnAxis(nf,t)}rotateZ(t){return this.rotateOnAxis(sf,t)}translateOnAxis(t,e){return tf.copy(t).applyQuaternion(this.quaternion),this.position.add(tf.multiplyScalar(e)),this}translateX(t){return this.translateOnAxis(ef,t)}translateY(t){return this.translateOnAxis(nf,t)}translateZ(t){return this.translateOnAxis(sf,t)}localToWorld(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(this.matrixWorld)}worldToLocal(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(fi.copy(this.matrixWorld).invert())}lookAt(t,e,i){t.isVector3?oa.copy(t):oa.set(t,e,i);let s=this.parent;this.updateWorldMatrix(!0,!1),Dr.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?fi.lookAt(Dr,oa,this.up):fi.lookAt(oa,Dr,this.up),this.quaternion.setFromRotationMatrix(fi),s&&(fi.extractRotation(s.matrixWorld),Vs.setFromRotationMatrix(fi),this.quaternion.premultiply(Vs.invert()))}add(t){if(arguments.length>1){for(let e=0;e<arguments.length;e++)this.add(arguments[e]);return this}return t===this?(se("Object3D.add: object can't be added as a child of itself.",t),this):(t&&t.isObject3D?(t.removeFromParent(),t.parent=this,this.children.push(t),t.dispatchEvent(rf),Ws.child=t,this.dispatchEvent(Ws),Ws.child=null):se("Object3D.add: object not an instance of THREE.Object3D.",t),this)}remove(t){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let e=this.children.indexOf(t);return e!==-1&&(t.parent=null,this.children.splice(e,1),t.dispatchEvent(fm),Xc.child=t,this.dispatchEvent(Xc),Xc.child=null),this}removeFromParent(){let t=this.parent;return t!==null&&t.remove(this),this}clear(){return this.remove(...this.children)}attach(t){return this.updateWorldMatrix(!0,!1),fi.copy(this.matrixWorld).invert(),t.parent!==null&&(t.parent.updateWorldMatrix(!0,!1),fi.multiply(t.parent.matrixWorld)),t.applyMatrix4(fi),t.removeFromParent(),t.parent=this,this.children.push(t),t.updateWorldMatrix(!1,!0),t.dispatchEvent(rf),Ws.child=t,this.dispatchEvent(Ws),Ws.child=null,this}getObjectById(t){return this.getObjectByProperty("id",t)}getObjectByName(t){return this.getObjectByProperty("name",t)}getObjectByProperty(t,e){if(this[t]===e)return this;for(let i=0,s=this.children.length;i<s;i++){let o=this.children[i].getObjectByProperty(t,e);if(o!==void 0)return o}}getObjectsByProperty(t,e,i=[]){this[t]===e&&i.push(this);let s=this.children;for(let r=0,o=s.length;r<o;r++)s[r].getObjectsByProperty(t,e,i);return i}getWorldPosition(t){return this.updateWorldMatrix(!0,!1),t.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Dr,t,hm),t}getWorldScale(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Dr,um,t),t}getWorldDirection(t){this.updateWorldMatrix(!0,!1);let e=this.matrixWorld.elements;return t.set(e[8],e[9],e[10]).normalize()}raycast(){}intersectsFrustum(){return!0}traverse(t){t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverse(t)}traverseVisible(t){if(this.visible===!1)return;t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverseVisible(t)}traverseAncestors(t){let e=this.parent;e!==null&&(t(e),e.traverseAncestors(t))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let t=this.pivot;if(t!==null){let e=t.x,i=t.y,s=t.z,r=this.matrix.elements;r[12]+=e-r[0]*e-r[4]*i-r[8]*s,r[13]+=i-r[1]*e-r[5]*i-r[9]*s,r[14]+=s-r[2]*e-r[6]*i-r[10]*s}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(t){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||t)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,t=!0);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].updateMatrixWorld(t)}updateWorldMatrix(t,e,i=!1){let s=this.parent;if(t===!0&&s!==null&&s.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||i)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,i=!0),e===!0){let r=this.children;for(let o=0,a=r.length;o<a;o++)r[o].updateWorldMatrix(!1,!0,i)}}toJSON(t){let e=t===void 0||typeof t=="string",i={};e&&(t={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let s={};s.uuid=this.uuid,s.type=this.type,s.name=this.name,s.castShadow=this.castShadow,s.receiveShadow=this.receiveShadow,s.visible=this.visible,s.frustumCulled=this.frustumCulled,s.renderOrder=this.renderOrder,s.static=this.static,s.matrixAutoUpdate=this.matrixAutoUpdate,Object.keys(this.userData).length>0&&(s.userData=this.userData),s.layers=this.layers.mask,s.matrix=this.matrix.toArray(),s.up=this.up.toArray(),this.pivot!==null&&(s.pivot=this.pivot.toArray()),this.morphTargetDictionary!==void 0&&(s.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(s.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(s.type="InstancedMesh",s.count=this.count,s.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(s.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(s.type="BatchedMesh",s.perObjectFrustumCulled=this.perObjectFrustumCulled,s.sortObjects=this.sortObjects,s.drawRanges=this._drawRanges,s.reservedRanges=this._reservedRanges,s.geometryInfo=this._geometryInfo.map(a=>({...a,boundingBox:a.boundingBox?a.boundingBox.toJSON():void 0,boundingSphere:a.boundingSphere?a.boundingSphere.toJSON():void 0})),s.instanceInfo=this._instanceInfo.map(a=>({...a})),s.availableInstanceIds=this._availableInstanceIds.slice(),s.availableGeometryIds=this._availableGeometryIds.slice(),s.nextIndexStart=this._nextIndexStart,s.nextVertexStart=this._nextVertexStart,s.geometryCount=this._geometryCount,s.maxInstanceCount=this._maxInstanceCount,s.maxVertexCount=this._maxVertexCount,s.maxIndexCount=this._maxIndexCount,s.geometryInitialized=this._geometryInitialized,s.matricesTexture=this._matricesTexture.toJSON(t),s.indirectTexture=this._indirectTexture.toJSON(t),this._colorsTexture!==null&&(s.colorsTexture=this._colorsTexture.toJSON(t)),this.boundingSphere!==null&&(s.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(s.boundingBox=this.boundingBox.toJSON()));function r(a,l){return a[l.uuid]===void 0&&(a[l.uuid]=l.toJSON(t)),l.uuid}if(this.isScene)this.background&&(this.background.isColor?s.background=this.background.toJSON():this.background.isTexture&&(s.background=this.background.toJSON(t).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(s.environment=this.environment.toJSON(t).uuid);else if(this.isMesh||this.isLine||this.isPoints){s.geometry=r(t.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let l=a.shapes;if(Array.isArray(l))for(let c=0,h=l.length;c<h;c++){let d=l[c];r(t.shapes,d)}else r(t.shapes,l)}}if(this.isSkinnedMesh&&(s.bindMode=this.bindMode,s.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(r(t.skeletons,this.skeleton),s.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let l=0,c=this.material.length;l<c;l++)a.push(r(t.materials,this.material[l]));s.material=a}else s.material=r(t.materials,this.material);if(this.children.length>0){s.children=[];for(let a=0;a<this.children.length;a++)s.children.push(this.children[a].toJSON(t).object)}if(this.animations.length>0){s.animations=[];for(let a=0;a<this.animations.length;a++){let l=this.animations[a];s.animations.push(r(t.animations,l))}}if(e){let a=o(t.geometries),l=o(t.materials),c=o(t.textures),h=o(t.images),d=o(t.shapes),u=o(t.skeletons),f=o(t.animations),_=o(t.nodes);a.length>0&&(i.geometries=a),l.length>0&&(i.materials=l),c.length>0&&(i.textures=c),h.length>0&&(i.images=h),d.length>0&&(i.shapes=d),u.length>0&&(i.skeletons=u),f.length>0&&(i.animations=f),_.length>0&&(i.nodes=_)}return i.object=s,i;function o(a){let l=[];for(let c in a){let h=a[c];delete h.metadata,l.push(h)}return l}}clone(t){return new this.constructor().copy(this,t)}copy(t,e=!0){if(this.name=t.name,this.up.copy(t.up),this.position.copy(t.position),this.rotation.order=t.rotation.order,this.quaternion.copy(t.quaternion),this.scale.copy(t.scale),this.pivot=t.pivot!==null?t.pivot.clone():null,this.matrix.copy(t.matrix),this.matrixWorld.copy(t.matrixWorld),this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrixWorldAutoUpdate=t.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=t.matrixWorldNeedsUpdate,this.layers.mask=t.layers.mask,this.visible=t.visible,this.castShadow=t.castShadow,this.receiveShadow=t.receiveShadow,this.frustumCulled=t.frustumCulled,this.renderOrder=t.renderOrder,this.static=t.static,this.animations=t.animations.slice(),this.userData=JSON.parse(JSON.stringify(t.userData)),e===!0)for(let i=0;i<t.children.length;i++){let s=t.children[i];this.add(s.clone())}return this}dispose(){this.dispatchEvent({type:"dispose"})}};qe.DEFAULT_UP=new Y(0,1,0);qe.DEFAULT_MATRIX_AUTO_UPDATE=!0;qe.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var _i=class extends qe{constructor(){super(),this.isGroup=!0,this.type="Group"}},dm={type:"move"},ar=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new _i,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new _i,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new Y,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new Y),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new _i,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new Y,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new Y,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(t){return this._targetRay!==null&&this._targetRay.dispatchEvent(t),this._grip!==null&&this._grip.dispatchEvent(t),this._hand!==null&&this._hand.dispatchEvent(t),this}connect(t){if(t&&t.hand){let e=this._hand;if(e)for(let i of t.hand.values())this._getHandJoint(e,i)}return this.dispatchEvent({type:"connected",data:t}),this}disconnect(t){return this.dispatchEvent({type:"disconnected",data:t}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(t,e,i){let s=null,r=null,o=null,a=this._targetRay,l=this._grip,c=this._hand;if(t&&e.session.visibilityState!=="visible-blurred"){if(c&&t.hand){o=!0;for(let M of t.hand.values()){let m=e.getJointPose(M,i),g=this._getHandJoint(c,M);m!==null&&(g.matrix.fromArray(m.transform.matrix),g.matrix.decompose(g.position,g.quaternion,g.scale),g.matrixWorldNeedsUpdate=!0,g.jointRadius=m.radius),g.visible=m!==null}let h=c.joints["index-finger-tip"],d=c.joints["thumb-tip"],u=h.position.distanceTo(d.position),f=.02,_=.005;c.inputState.pinching&&u>f+_?(c.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:t.handedness,target:this})):!c.inputState.pinching&&u<=f-_&&(c.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:t.handedness,target:this}))}else l!==null&&t.gripSpace&&(r=e.getPose(t.gripSpace,i),r!==null&&(l.matrix.fromArray(r.transform.matrix),l.matrix.decompose(l.position,l.quaternion,l.scale),l.matrixWorldNeedsUpdate=!0,r.linearVelocity?(l.hasLinearVelocity=!0,l.linearVelocity.copy(r.linearVelocity)):l.hasLinearVelocity=!1,r.angularVelocity?(l.hasAngularVelocity=!0,l.angularVelocity.copy(r.angularVelocity)):l.hasAngularVelocity=!1,l.eventsEnabled&&l.dispatchEvent({type:"gripUpdated",data:t,target:this})));a!==null&&(s=e.getPose(t.targetRaySpace,i),s===null&&r!==null&&(s=r),s!==null&&(a.matrix.fromArray(s.transform.matrix),a.matrix.decompose(a.position,a.quaternion,a.scale),a.matrixWorldNeedsUpdate=!0,s.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(s.linearVelocity)):a.hasLinearVelocity=!1,s.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(s.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(dm)))}return a!==null&&(a.visible=s!==null),l!==null&&(l.visible=r!==null),c!==null&&(c.visible=o!==null),this}_getHandJoint(t,e){if(t.joints[e.jointName]===void 0){let i=new _i;i.matrixAutoUpdate=!1,i.visible=!1,t.joints[e.jointName]=i,t.add(i)}return t.joints[e.jointName]}},fd={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},Bi={h:0,s:0,l:0},aa={h:0,s:0,l:0};function qc(n,t,e){return e<0&&(e+=1),e>1&&(e-=1),e<1/6?n+(t-n)*6*e:e<1/2?t:e<2/3?n+(t-n)*6*(2/3-e):n}var fe=class{constructor(t,e,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(t,e,i)}set(t,e,i){if(e===void 0&&i===void 0){let s=t;s&&s.isColor?this.copy(s):typeof s=="number"?this.setHex(s):typeof s=="string"&&this.setStyle(s)}else this.setRGB(t,e,i);return this}setScalar(t){return this.r=t,this.g=t,this.b=t,this}setHex(t,e=fn){return t=Math.floor(t),this.r=(t>>16&255)/255,this.g=(t>>8&255)/255,this.b=(t&255)/255,ve.colorSpaceToWorking(this,e),this}setRGB(t,e,i,s=ve.workingColorSpace){return this.r=t,this.g=e,this.b=i,ve.colorSpaceToWorking(this,s),this}setHSL(t,e,i,s=ve.workingColorSpace){if(t=em(t,1),e=xe(e,0,1),i=xe(i,0,1),e===0)this.r=this.g=this.b=i;else{let r=i<=.5?i*(1+e):i+e-i*e,o=2*i-r;this.r=qc(o,r,t+1/3),this.g=qc(o,r,t),this.b=qc(o,r,t-1/3)}return ve.colorSpaceToWorking(this,s),this}setStyle(t,e=fn){function i(r){r!==void 0&&parseFloat(r)<1&&ee("Color: Alpha component of "+t+" will be ignored.")}let s;if(s=/^(\w+)\(([^\)]*)\)/.exec(t)){let r,o=s[1],a=s[2];switch(o){case"rgb":case"rgba":if(r=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(255,parseInt(r[1],10))/255,Math.min(255,parseInt(r[2],10))/255,Math.min(255,parseInt(r[3],10))/255,e);if(r=/^\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(100,parseFloat(r[1]))/100,Math.min(100,parseFloat(r[2]))/100,Math.min(100,parseFloat(r[3]))/100,e);break;case"hsl":case"hsla":if(r=/^\s*([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setHSL(parseFloat(r[1])/360,parseFloat(r[2])/100,parseFloat(r[3])/100,e);break;default:ee("Color: Unknown color model "+t)}}else if(s=/^\#([A-Fa-f\d]+)$/.exec(t)){let r=s[1],o=r.length;if(o===3)return this.setRGB(parseInt(r.charAt(0),16)/15,parseInt(r.charAt(1),16)/15,parseInt(r.charAt(2),16)/15,e);if(o===6)return this.setHex(parseInt(r,16),e);ee("Color: Invalid hex color "+t)}else if(t&&t.length>0)return this.setColorName(t,e);return this}setColorName(t,e=fn){let i=fd[t.toLowerCase()];return i!==void 0?this.setHex(i,e):ee("Color: Unknown color "+t),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(t){return this.r=t.r,this.g=t.g,this.b=t.b,this}copySRGBToLinear(t){return this.r=xi(t.r),this.g=xi(t.g),this.b=xi(t.b),this}copyLinearToSRGB(t){return this.r=er(t.r),this.g=er(t.g),this.b=er(t.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(t=fn){return ve.workingToColorSpace(an.copy(this),t),Math.round(xe(an.r*255,0,255))*65536+Math.round(xe(an.g*255,0,255))*256+Math.round(xe(an.b*255,0,255))}getHexString(t=fn){return("000000"+this.getHex(t).toString(16)).slice(-6)}getHSL(t,e=ve.workingColorSpace){ve.workingToColorSpace(an.copy(this),e);let i=an.r,s=an.g,r=an.b,o=Math.max(i,s,r),a=Math.min(i,s,r),l,c,h=(a+o)/2;if(a===o)l=0,c=0;else{let d=o-a;switch(c=h<=.5?d/(o+a):d/(2-o-a),o){case i:l=(s-r)/d+(s<r?6:0);break;case s:l=(r-i)/d+2;break;case r:l=(i-s)/d+4;break}l/=6}return t.h=l,t.s=c,t.l=h,t}getRGB(t,e=ve.workingColorSpace){return ve.workingToColorSpace(an.copy(this),e),t.r=an.r,t.g=an.g,t.b=an.b,t}getStyle(t=fn){ve.workingToColorSpace(an.copy(this),t);let e=an.r,i=an.g,s=an.b;return t!==fn?`color(${t} ${e.toFixed(3)} ${i.toFixed(3)} ${s.toFixed(3)})`:`rgb(${Math.round(e*255)},${Math.round(i*255)},${Math.round(s*255)})`}offsetHSL(t,e,i){return this.getHSL(Bi),this.setHSL(Bi.h+t,Bi.s+e,Bi.l+i)}add(t){return this.r+=t.r,this.g+=t.g,this.b+=t.b,this}addColors(t,e){return this.r=t.r+e.r,this.g=t.g+e.g,this.b=t.b+e.b,this}addScalar(t){return this.r+=t,this.g+=t,this.b+=t,this}sub(t){return this.r=Math.max(0,this.r-t.r),this.g=Math.max(0,this.g-t.g),this.b=Math.max(0,this.b-t.b),this}multiply(t){return this.r*=t.r,this.g*=t.g,this.b*=t.b,this}multiplyScalar(t){return this.r*=t,this.g*=t,this.b*=t,this}lerp(t,e){return this.r+=(t.r-this.r)*e,this.g+=(t.g-this.g)*e,this.b+=(t.b-this.b)*e,this}lerpColors(t,e,i){return this.r=t.r+(e.r-t.r)*i,this.g=t.g+(e.g-t.g)*i,this.b=t.b+(e.b-t.b)*i,this}lerpHSL(t,e){this.getHSL(Bi),t.getHSL(aa);let i=zc(Bi.h,aa.h,e),s=zc(Bi.s,aa.s,e),r=zc(Bi.l,aa.l,e);return this.setHSL(i,s,r),this}setFromVector3(t){return this.r=t.x,this.g=t.y,this.b=t.z,this}applyMatrix3(t){let e=this.r,i=this.g,s=this.b,r=t.elements;return this.r=r[0]*e+r[3]*i+r[6]*s,this.g=r[1]*e+r[4]*i+r[7]*s,this.b=r[2]*e+r[5]*i+r[8]*s,this}equals(t){return t.r===this.r&&t.g===this.g&&t.b===this.b}fromArray(t,e=0){return this.r=t[e],this.g=t[e+1],this.b=t[e+2],this}toArray(t=[],e=0){return t[e]=this.r,t[e+1]=this.g,t[e+2]=this.b,t}fromBufferAttribute(t,e){return this.r=t.getX(e),this.g=t.getY(e),this.b=t.getZ(e),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},an=new fe;fe.NAMES=fd;var Vi=class extends qe{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new Un,this.environmentIntensity=1,this.environmentRotation=new Un,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(t,e){return super.copy(t,e),this.background=t.background!==null?t.background.clone():null,this.environment=t.environment!==null?t.environment.clone():null,this.fog=t.fog!==null?t.fog.clone():null,this.backgroundBlurriness=t.backgroundBlurriness,this.backgroundIntensity=t.backgroundIntensity,this.backgroundRotation.copy(t.backgroundRotation),this.environmentIntensity=t.environmentIntensity,this.environmentRotation.copy(t.environmentRotation),this.overrideMaterial=t.overrideMaterial!==null?t.overrideMaterial.clone():null,this.matrixAutoUpdate=t.matrixAutoUpdate,this}toJSON(t){let e=super.toJSON(t);return this.fog!==null&&(e.object.fog=this.fog.toJSON()),e.object.backgroundBlurriness=this.backgroundBlurriness,e.object.backgroundIntensity=this.backgroundIntensity,e.object.backgroundRotation=this.backgroundRotation.toArray(),e.object.environmentIntensity=this.environmentIntensity,e.object.environmentRotation=this.environmentRotation.toArray(),e}},Hn=new Y,di=new Y,Yc=new Y,pi=new Y,Xs=new Y,qs=new Y,of=new Y,$c=new Y,Zc=new Y,Jc=new Y,Kc=new Fe,Qc=new Fe,jc=new Fe,Gi=class n{constructor(t=new Y,e=new Y,i=new Y){this.a=t,this.b=e,this.c=i}static getNormal(t,e,i,s){s.subVectors(i,e),Hn.subVectors(t,e),s.cross(Hn);let r=s.lengthSq();return r>0?s.multiplyScalar(1/Math.sqrt(r)):s.set(0,0,0)}static getBarycoord(t,e,i,s,r){Hn.subVectors(s,e),di.subVectors(i,e),Yc.subVectors(t,e);let o=Hn.dot(Hn),a=Hn.dot(di),l=Hn.dot(Yc),c=di.dot(di),h=di.dot(Yc),d=o*c-a*a;if(d===0)return r.set(0,0,0),null;let u=1/d,f=(c*l-a*h)*u,_=(o*h-a*l)*u;return r.set(1-f-_,_,f)}static containsPoint(t,e,i,s){return this.getBarycoord(t,e,i,s,pi)===null?!1:pi.x>=0&&pi.y>=0&&pi.x+pi.y<=1}static getInterpolation(t,e,i,s,r,o,a,l){return this.getBarycoord(t,e,i,s,pi)===null?(l.x=0,l.y=0,"z"in l&&(l.z=0),"w"in l&&(l.w=0),null):(l.setScalar(0),l.addScaledVector(r,pi.x),l.addScaledVector(o,pi.y),l.addScaledVector(a,pi.z),l)}static getInterpolatedAttribute(t,e,i,s,r,o){return Kc.setScalar(0),Qc.setScalar(0),jc.setScalar(0),Kc.fromBufferAttribute(t,e),Qc.fromBufferAttribute(t,i),jc.fromBufferAttribute(t,s),o.setScalar(0),o.addScaledVector(Kc,r.x),o.addScaledVector(Qc,r.y),o.addScaledVector(jc,r.z),o}static isFrontFacing(t,e,i,s){return Hn.subVectors(i,e),di.subVectors(t,e),Hn.cross(di).dot(s)<0}set(t,e,i){return this.a.copy(t),this.b.copy(e),this.c.copy(i),this}setFromPointsAndIndices(t,e,i,s){return this.a.copy(t[e]),this.b.copy(t[i]),this.c.copy(t[s]),this}setFromAttributeAndIndices(t,e,i,s){return this.a.fromBufferAttribute(t,e),this.b.fromBufferAttribute(t,i),this.c.fromBufferAttribute(t,s),this}clone(){return new this.constructor().copy(this)}copy(t){return this.a.copy(t.a),this.b.copy(t.b),this.c.copy(t.c),this}getArea(){return Hn.subVectors(this.c,this.b),di.subVectors(this.a,this.b),Hn.cross(di).length()*.5}getMidpoint(t){return t.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(t){return n.getNormal(this.a,this.b,this.c,t)}getPlane(t){return t.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(t,e){return n.getBarycoord(t,this.a,this.b,this.c,e)}getInterpolation(t,e,i,s,r){return n.getInterpolation(t,this.a,this.b,this.c,e,i,s,r)}containsPoint(t){return n.containsPoint(t,this.a,this.b,this.c)}isFrontFacing(t){return n.isFrontFacing(this.a,this.b,this.c,t)}intersectsBox(t){return t.intersectsTriangle(this)}closestPointToPoint(t,e){let i=this.a,s=this.b,r=this.c,o,a;Xs.subVectors(s,i),qs.subVectors(r,i),$c.subVectors(t,i);let l=Xs.dot($c),c=qs.dot($c);if(l<=0&&c<=0)return e.copy(i);Zc.subVectors(t,s);let h=Xs.dot(Zc),d=qs.dot(Zc);if(h>=0&&d<=h)return e.copy(s);let u=l*d-h*c;if(u<=0&&l>=0&&h<=0&&l-h>0)return o=l/(l-h),e.copy(i).addScaledVector(Xs,o);Jc.subVectors(t,r);let f=Xs.dot(Jc),_=qs.dot(Jc);if(_>=0&&f<=_)return e.copy(r);let M=f*c-l*_;if(M<=0&&c>=0&&_<=0)return a=c/(c-_),e.copy(i).addScaledVector(qs,a);let m=h*_-f*d;if(m<=0&&d-h>=0&&f-_>=0)return of.subVectors(r,s),a=(d-h)/(d-h+(f-_)),e.copy(s).addScaledVector(of,a);let g=1/(m+M+u);return o=M*g,a=u*g,e.copy(i).addScaledVector(Xs,o).addScaledVector(qs,a)}equals(t){return t.a.equals(this.a)&&t.b.equals(this.b)&&t.c.equals(this.c)}},ni=class{constructor(t=new Y(1/0,1/0,1/0),e=new Y(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=t,this.max=e}set(t,e){return this.min.copy(t),this.max.copy(e),this}setFromArray(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e+=3)this.expandByPoint(Gn.fromArray(t,e));return this}setFromBufferAttribute(t){this.makeEmpty();for(let e=0,i=t.count;e<i;e++)this.expandByPoint(Gn.fromBufferAttribute(t,e));return this}setFromPoints(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e++)this.expandByPoint(t[e]);return this}setFromCenterAndSize(t,e){let i=Gn.copy(e).multiplyScalar(.5);return this.min.copy(t).sub(i),this.max.copy(t).add(i),this}setFromObject(t,e=!1){return this.makeEmpty(),this.expandByObject(t,e)}clone(){return new this.constructor().copy(this)}copy(t){return this.min.copy(t.min),this.max.copy(t.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(t){return this.isEmpty()?t.set(0,0,0):t.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(t){return this.isEmpty()?t.set(0,0,0):t.subVectors(this.max,this.min)}expandByPoint(t){return this.min.min(t),this.max.max(t),this}expandByVector(t){return this.min.sub(t),this.max.add(t),this}expandByScalar(t){return this.min.addScalar(-t),this.max.addScalar(t),this}expandByObject(t,e=!1){t.updateWorldMatrix(!1,!1);let i=t.geometry;if(i!==void 0){let r=i.getAttribute("position");if(e===!0&&r!==void 0&&t.isInstancedMesh!==!0&&t.isBatchedMesh!==!0)for(let o=0,a=r.count;o<a;o++)t.isMesh===!0?t.getVertexPosition(o,Gn):Gn.fromBufferAttribute(r,o),Gn.applyMatrix4(t.matrixWorld),this.expandByPoint(Gn);else t.boundingBox!==void 0?(t.boundingBox===null&&t.computeBoundingBox(),la.copy(t.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),la.copy(i.boundingBox)),la.applyMatrix4(t.matrixWorld),this.union(la)}let s=t.children;for(let r=0,o=s.length;r<o;r++)this.expandByObject(s[r],e);return this}containsPoint(t){return t.x>=this.min.x&&t.x<=this.max.x&&t.y>=this.min.y&&t.y<=this.max.y&&t.z>=this.min.z&&t.z<=this.max.z}containsBox(t){return this.min.x<=t.min.x&&t.max.x<=this.max.x&&this.min.y<=t.min.y&&t.max.y<=this.max.y&&this.min.z<=t.min.z&&t.max.z<=this.max.z}getParameter(t,e){return e.set((t.x-this.min.x)/(this.max.x-this.min.x),(t.y-this.min.y)/(this.max.y-this.min.y),(t.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(t){return t.max.x>=this.min.x&&t.min.x<=this.max.x&&t.max.y>=this.min.y&&t.min.y<=this.max.y&&t.max.z>=this.min.z&&t.min.z<=this.max.z}intersectsSphere(t){return this.clampPoint(t.center,Gn),Gn.distanceToSquared(t.center)<=t.radius*t.radius}intersectsPlane(t){let e,i;return t.normal.x>0?(e=t.normal.x*this.min.x,i=t.normal.x*this.max.x):(e=t.normal.x*this.max.x,i=t.normal.x*this.min.x),t.normal.y>0?(e+=t.normal.y*this.min.y,i+=t.normal.y*this.max.y):(e+=t.normal.y*this.max.y,i+=t.normal.y*this.min.y),t.normal.z>0?(e+=t.normal.z*this.min.z,i+=t.normal.z*this.max.z):(e+=t.normal.z*this.max.z,i+=t.normal.z*this.min.z),e<=-t.constant&&i>=-t.constant}intersectsTriangle(t){if(this.isEmpty())return!1;this.getCenter(Nr),ca.subVectors(this.max,Nr),Ys.subVectors(t.a,Nr),$s.subVectors(t.b,Nr),Zs.subVectors(t.c,Nr),ki.subVectors($s,Ys),zi.subVectors(Zs,$s),us.subVectors(Ys,Zs);let e=[0,-ki.z,ki.y,0,-zi.z,zi.y,0,-us.z,us.y,ki.z,0,-ki.x,zi.z,0,-zi.x,us.z,0,-us.x,-ki.y,ki.x,0,-zi.y,zi.x,0,-us.y,us.x,0];return!th(e,Ys,$s,Zs,ca)||(e=[1,0,0,0,1,0,0,0,1],!th(e,Ys,$s,Zs,ca))?!1:(ha.crossVectors(ki,zi),e=[ha.x,ha.y,ha.z],th(e,Ys,$s,Zs,ca))}clampPoint(t,e){return e.copy(t).clamp(this.min,this.max)}distanceToPoint(t){return this.clampPoint(t,Gn).distanceTo(t)}getBoundingSphere(t){return this.isEmpty()?t.makeEmpty():(this.getCenter(t.center),t.radius=this.getSize(Gn).length()*.5),t}intersect(t){return this.min.max(t.min),this.max.min(t.max),this.isEmpty()&&this.makeEmpty(),this}union(t){return this.min.min(t.min),this.max.max(t.max),this}applyMatrix4(t){return this.isEmpty()?this:(mi[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(t),mi[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(t),mi[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(t),mi[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(t),mi[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(t),mi[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(t),mi[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(t),mi[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(t),this.setFromPoints(mi),this)}translate(t){return this.min.add(t),this.max.add(t),this}equals(t){return t.min.equals(this.min)&&t.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(t){return this.min.fromArray(t.min),this.max.fromArray(t.max),this}},mi=[new Y,new Y,new Y,new Y,new Y,new Y,new Y,new Y],Gn=new Y,la=new ni,Ys=new Y,$s=new Y,Zs=new Y,ki=new Y,zi=new Y,us=new Y,Nr=new Y,ca=new Y,ha=new Y,fs=new Y;function th(n,t,e,i,s){for(let r=0,o=n.length-3;r<=o;r+=3){fs.fromArray(n,r);let a=s.x*Math.abs(fs.x)+s.y*Math.abs(fs.y)+s.z*Math.abs(fs.z),l=t.dot(fs),c=e.dot(fs),h=i.dot(fs);if(Math.max(-Math.max(l,c,h),Math.min(l,c,h))>a)return!1}return!0}var Ve=new Y,ua=new Mt,pm=0,Vn=class extends ei{constructor(t,e,i=!1){if(super(),Array.isArray(t))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:pm++}),this.name="",this.array=t,this.itemSize=e,this.count=t!==void 0?t.length/e:0,this.normalized=i,this.usage=od,this.updateRanges=[],this.gpuType=On,this.version=0,this._normalizationScale=t!==void 0?Yh(t):void 0}onUploadCallback(){}set needsUpdate(t){t===!0&&this.version++}setUsage(t){return this.usage=t,this}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}copy(t){return this.name=t.name,this.array=new t.array.constructor(t.array),this.itemSize=t.itemSize,this.count=t.count,this.normalized=t.normalized,this.usage=t.usage,this.gpuType=t.gpuType,this._normalizationScale=t._normalizationScale,this}copyAt(t,e,i){t*=this.itemSize,i*=e.itemSize;for(let s=0,r=this.itemSize;s<r;s++)this.array[t+s]=e.array[i+s];return this}copyArray(t){return this.array.set(t),this}applyMatrix3(t){if(this.itemSize===2)for(let e=0,i=this.count;e<i;e++)ua.fromBufferAttribute(this,e),ua.applyMatrix3(t),this.setXY(e,ua.x,ua.y);else if(this.itemSize===3)for(let e=0,i=this.count;e<i;e++)Ve.fromBufferAttribute(this,e),Ve.applyMatrix3(t),this.setXYZ(e,Ve.x,Ve.y,Ve.z);return this}applyMatrix4(t){for(let e=0,i=this.count;e<i;e++)Ve.fromBufferAttribute(this,e),Ve.applyMatrix4(t),this.setXYZ(e,Ve.x,Ve.y,Ve.z);return this}applyNormalMatrix(t){for(let e=0,i=this.count;e<i;e++)Ve.fromBufferAttribute(this,e),Ve.applyNormalMatrix(t),this.setXYZ(e,Ve.x,Ve.y,Ve.z);return this}transformDirection(t){for(let e=0,i=this.count;e<i;e++)Ve.fromBufferAttribute(this,e),Ve.transformDirection(t),this.setXYZ(e,Ve.x,Ve.y,Ve.z);return this}set(t,e=0){return this.array.set(t,e),this}getComponent(t,e){let i=this.array[t*this.itemSize+e];return this.normalized&&(i=this._denormalize(i)),i}setComponent(t,e,i){return this.normalized&&(i=this._normalize(i)),this.array[t*this.itemSize+e]=i,this}getX(t){let e=this.array[t*this.itemSize];return this.normalized&&(e=this._denormalize(e)),e}setX(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize]=e,this}getY(t){let e=this.array[t*this.itemSize+1];return this.normalized&&(e=this._denormalize(e)),e}setY(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+1]=e,this}getZ(t){let e=this.array[t*this.itemSize+2];return this.normalized&&(e=this._denormalize(e)),e}setZ(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+2]=e,this}getW(t){let e=this.array[t*this.itemSize+3];return this.normalized&&(e=this._denormalize(e)),e}setW(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+3]=e,this}setXY(t,e,i){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i)),this.array[t+0]=e,this.array[t+1]=i,this}setXYZ(t,e,i,s){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this}setXYZW(t,e,i,s,r){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s),r=this._normalize(r)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this.array[t+3]=r,this}onUpload(t){return this.onUploadCallback=t,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let t={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return t.name=this.name,t.usage=this.usage,t.gpuType=this.gpuType,t}dispose(){this.dispatchEvent({type:"dispose"})}_denormalize(t){let e=this._normalizationScale;return e!==void 0?Math.max(t/e,-1):nm(t,this.array)}_normalize(t){let e=this._normalizationScale;return e!==void 0?Math.round(t*e):im(t,this.array)}};var Yr=class extends Vn{constructor(t,e,i){super(new Uint16Array(t),e,i)}};var $r=class extends Vn{constructor(t,e,i){super(new Uint32Array(t),e,i)}};var Me=class extends Vn{constructor(t,e,i){super(new Float32Array(t),e,i)}},mm=new ni,Ur=new Y,eh=new Y,Wi=class{constructor(t=new Y,e=-1){this.isSphere=!0,this.center=t,this.radius=e}set(t,e){return this.center.copy(t),this.radius=e,this}setFromPoints(t,e){let i=this.center;e!==void 0?i.copy(e):mm.setFromPoints(t).getCenter(i);let s=0;for(let r=0,o=t.length;r<o;r++)s=Math.max(s,i.distanceToSquared(t[r]));return this.radius=Math.sqrt(s),this}copy(t){return this.center.copy(t.center),this.radius=t.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(t){return t.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(t){return t.distanceTo(this.center)-this.radius}intersectsSphere(t){let e=this.radius+t.radius;return t.center.distanceToSquared(this.center)<=e*e}intersectsBox(t){return t.intersectsSphere(this)}intersectsPlane(t){return Math.abs(t.distanceToPoint(this.center))<=this.radius}clampPoint(t,e){let i=this.center.distanceToSquared(t);return e.copy(t),i>this.radius*this.radius&&(e.sub(this.center).normalize(),e.multiplyScalar(this.radius).add(this.center)),e}getBoundingBox(t){return this.isEmpty()?(t.makeEmpty(),t):(t.set(this.center,this.center),t.expandByScalar(this.radius),t)}applyMatrix4(t){return this.center.applyMatrix4(t),this.radius=this.radius*t.getMaxScaleOnAxis(),this}translate(t){return this.center.add(t),this}expandByPoint(t){if(this.isEmpty())return this.center.copy(t),this.radius=0,this;Ur.subVectors(t,this.center);let e=Ur.lengthSq();if(e>this.radius*this.radius){let i=Math.sqrt(e),s=(i-this.radius)*.5;this.center.addScaledVector(Ur,s/i),this.radius+=s}return this}union(t){return t.isEmpty()?this:this.isEmpty()?(this.copy(t),this):(this.center.equals(t.center)===!0?this.radius=Math.max(this.radius,t.radius):(eh.subVectors(t.center,this.center).setLength(t.radius),this.expandByPoint(Ur.copy(t.center).add(eh)),this.expandByPoint(Ur.copy(t.center).sub(eh))),this)}equals(t){return t.center.equals(this.center)&&t.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(t){return this.radius=t.radius,this.center.fromArray(t.center),this}},gm=0,Dn=new Ie,nh=new qe,Js=new Y,Sn=new ni,Fr=new ni,Qe=new Y,en=class n extends ei{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:gm++}),this.uuid=mr(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={},this._transformed=!1}getIndex(){return this.index}setIndex(t){return Array.isArray(t)?this.index=new(jp(t)?$r:Yr)(t,1):this.index=t,this}setIndirect(t,e=0){return this.indirect=t,this.indirectOffset=e,this}getIndirect(){return this.indirect}getAttribute(t){return this.attributes[t]}setAttribute(t,e){return this.attributes[t]=e,this}deleteAttribute(t){return delete this.attributes[t],this}hasAttribute(t){return this.attributes[t]!==void 0}addGroup(t,e,i=0){this.groups.push({start:t,count:e,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(t,e){this.drawRange.start=t,this.drawRange.count=e}applyMatrix4(t){let e=this.attributes.position;e!==void 0&&(e.applyMatrix4(t),e.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let r=new ce().getNormalMatrix(t);i.applyNormalMatrix(r),i.needsUpdate=!0}let s=this.attributes.tangent;return s!==void 0&&(s.transformDirection(t),s.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this._transformed=!0,this}applyQuaternion(t){return Dn.makeRotationFromQuaternion(t),this.applyMatrix4(Dn),this}rotateX(t){return Dn.makeRotationX(t),this.applyMatrix4(Dn),this}rotateY(t){return Dn.makeRotationY(t),this.applyMatrix4(Dn),this}rotateZ(t){return Dn.makeRotationZ(t),this.applyMatrix4(Dn),this}translate(t,e,i){return Dn.makeTranslation(t,e,i),this.applyMatrix4(Dn),this}scale(t,e,i){return Dn.makeScale(t,e,i),this.applyMatrix4(Dn),this}lookAt(t){return nh.lookAt(t),nh.updateMatrix(),this.applyMatrix4(nh.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(Js).negate(),this.translate(Js.x,Js.y,Js.z),this}setFromPoints(t){let e=this.getAttribute("position");if(e===void 0){let i=[];for(let s=0,r=t.length;s<r;s++){let o=t[s];i.push(o.x,o.y,o.z||0)}this.setAttribute("position",new Me(i,3))}else{let i=Math.min(t.length,e.count);for(let s=0;s<i;s++){let r=t[s];e.setXYZ(s,r.x,r.y,r.z||0)}t.length>e.count&&ee("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),e.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new ni);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){se("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new Y(-1/0,-1/0,-1/0),new Y(1/0,1/0,1/0));return}if(t!==void 0){if(this.boundingBox.setFromBufferAttribute(t),e)for(let i=0,s=e.length;i<s;i++){let r=e[i];Sn.setFromBufferAttribute(r),this.morphTargetsRelative?(Qe.addVectors(this.boundingBox.min,Sn.min),this.boundingBox.expandByPoint(Qe),Qe.addVectors(this.boundingBox.max,Sn.max),this.boundingBox.expandByPoint(Qe)):(this.boundingBox.expandByPoint(Sn.min),this.boundingBox.expandByPoint(Sn.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&se('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new Wi);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){se("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new Y,1/0);return}if(t){let i=this.boundingSphere.center;if(Sn.setFromBufferAttribute(t),e)for(let r=0,o=e.length;r<o;r++){let a=e[r];Fr.setFromBufferAttribute(a),this.morphTargetsRelative?(Qe.addVectors(Sn.min,Fr.min),Sn.expandByPoint(Qe),Qe.addVectors(Sn.max,Fr.max),Sn.expandByPoint(Qe)):(Sn.expandByPoint(Fr.min),Sn.expandByPoint(Fr.max))}Sn.getCenter(i);let s=0;for(let r=0,o=t.count;r<o;r++)Qe.fromBufferAttribute(t,r),s=Math.max(s,i.distanceToSquared(Qe));if(e)for(let r=0,o=e.length;r<o;r++){let a=e[r],l=this.morphTargetsRelative;for(let c=0,h=a.count;c<h;c++)Qe.fromBufferAttribute(a,c),l&&(Js.fromBufferAttribute(t,c),Qe.add(Js)),s=Math.max(s,i.distanceToSquared(Qe))}this.boundingSphere.radius=Math.sqrt(s),isNaN(this.boundingSphere.radius)&&se('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let t=this.index,e=this.attributes;if(t===null||e.position===void 0||e.normal===void 0||e.uv===void 0){se("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=e.position,s=e.normal,r=e.uv,o=this.getAttribute("tangent");(o===void 0||o.count!==i.count)&&(o=new Vn(new Float32Array(4*i.count),4),this.setAttribute("tangent",o));let a=[],l=[],c=new Uint8Array(i.count);for(let E=0;E<i.count;E++)a[E]=new Y,l[E]=new Y;let h=new Y,d=new Y,u=new Y,f=new Mt,_=new Mt,M=new Mt,m=new Y,g=new Y;function x(E,A,C){c[E]=c[A]=c[C]=1,h.fromBufferAttribute(i,E),d.fromBufferAttribute(i,A),u.fromBufferAttribute(i,C),f.fromBufferAttribute(r,E),_.fromBufferAttribute(r,A),M.fromBufferAttribute(r,C),d.sub(h),u.sub(h),_.sub(f),M.sub(f);let O=1/(_.x*M.y-M.x*_.y);isFinite(O)&&(m.copy(d).multiplyScalar(M.y).addScaledVector(u,-_.y).multiplyScalar(O),g.copy(u).multiplyScalar(_.x).addScaledVector(d,-M.x).multiplyScalar(O),a[E].add(m),a[A].add(m),a[C].add(m),l[E].add(g),l[A].add(g),l[C].add(g))}let w=this.groups;w.length===0&&(w=[{start:0,count:t.count}]);for(let E=0,A=w.length;E<A;++E){let C=w[E],O=C.start,H=C.count;for(let U=O,N=O+H;U<N;U+=3)x(t.getX(U+0),t.getX(U+1),t.getX(U+2))}let v=new Y,R=new Y,T=new Y,p=new Y;function y(E){T.fromBufferAttribute(s,E),p.copy(T);let A=a[E];v.copy(A),v.sub(T.multiplyScalar(T.dot(A))).normalize(),R.crossVectors(p,A);let O=R.dot(l[E])<0?-1:1;o.setXYZW(E,v.x,v.y,v.z,O)}for(let E=0,A=i.count;E<A;++E)c[E]&&y(E);this._transformed=!0}computeVertexNormals(){let t=this.index,e=this.getAttribute("position");if(e!==void 0){let i=this.getAttribute("normal");if(i===void 0||i.count!==e.count)i=new Vn(new Float32Array(e.count*3),3),this.setAttribute("normal",i);else for(let u=0,f=i.count;u<f;u++)i.setXYZ(u,0,0,0);let s=new Y,r=new Y,o=new Y,a=new Y,l=new Y,c=new Y,h=new Y,d=new Y;if(t)for(let u=0,f=t.count;u<f;u+=3){let _=t.getX(u+0),M=t.getX(u+1),m=t.getX(u+2);s.fromBufferAttribute(e,_),r.fromBufferAttribute(e,M),o.fromBufferAttribute(e,m),h.subVectors(o,r),d.subVectors(s,r),h.cross(d),a.fromBufferAttribute(i,_),l.fromBufferAttribute(i,M),c.fromBufferAttribute(i,m),a.add(h),l.add(h),c.add(h),i.setXYZ(_,a.x,a.y,a.z),i.setXYZ(M,l.x,l.y,l.z),i.setXYZ(m,c.x,c.y,c.z)}else for(let u=0,f=e.count;u<f;u+=3)s.fromBufferAttribute(e,u+0),r.fromBufferAttribute(e,u+1),o.fromBufferAttribute(e,u+2),h.subVectors(o,r),d.subVectors(s,r),h.cross(d),i.setXYZ(u+0,h.x,h.y,h.z),i.setXYZ(u+1,h.x,h.y,h.z),i.setXYZ(u+2,h.x,h.y,h.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let t=this.attributes.normal;for(let e=0,i=t.count;e<i;e++)Qe.fromBufferAttribute(t,e),Qe.normalize(),t.setXYZ(e,Qe.x,Qe.y,Qe.z)}toNonIndexed(){function t(a,l){let c=a.array,h=a.itemSize,d=a.normalized,u=new c.constructor(l.length*h),f=0,_=0;for(let M=0,m=l.length;M<m;M++){a.isInterleavedBufferAttribute?f=l[M]*a.data.stride+a.offset:f=l[M]*h;for(let g=0;g<h;g++)u[_++]=c[f++]}return new Vn(u,h,d)}if(this.index===null)return ee("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let e=new n,i=this.index.array,s=this.attributes;for(let a in s){let l=s[a],c=t(l,i);e.setAttribute(a,c)}let r=this.morphAttributes;for(let a in r){let l=[],c=r[a];for(let h=0,d=c.length;h<d;h++){let u=c[h],f=t(u,i);l.push(f)}e.morphAttributes[a]=l}e.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,l=o.length;a<l;a++){let c=o[a];e.addGroup(c.start,c.count,c.materialIndex)}return e}toJSON(){let t={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(t.uuid=this.uuid,t.type=this.parameters!==void 0&&this._transformed===!0?"BufferGeometry":this.type,t.name=this.name,Object.keys(this.userData).length>0&&(t.userData=this.userData),this.parameters!==void 0&&this._transformed!==!0){let l=this.parameters;for(let c in l)l[c]!==void 0&&(t[c]=l[c]);return t}t.data={attributes:{}};let e=this.index;e!==null&&(t.data.index={type:e.array.constructor.name,array:Array.prototype.slice.call(e.array)});let i=this.attributes;for(let l in i){let c=i[l];t.data.attributes[l]=c.toJSON(t.data)}let s={},r=!1;for(let l in this.morphAttributes){let c=this.morphAttributes[l],h=[];for(let d=0,u=c.length;d<u;d++){let f=c[d];h.push(f.toJSON(t.data))}h.length>0&&(s[l]=h,r=!0)}r&&(t.data.morphAttributes=s,t.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(t.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(t.data.boundingSphere=a.toJSON()),t}clone(){return new this.constructor().copy(this)}copy(t){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let e={};this.name=t.name;let i=t.index;i!==null&&this.setIndex(i.clone());let s=t.attributes;for(let c in s){let h=s[c];this.setAttribute(c,h.clone(e))}let r=t.morphAttributes;for(let c in r){let h=[],d=r[c];for(let u=0,f=d.length;u<f;u++)h.push(d[u].clone(e));this.morphAttributes[c]=h}this.morphTargetsRelative=t.morphTargetsRelative;let o=t.groups;for(let c=0,h=o.length;c<h;c++){let d=o[c];this.addGroup(d.start,d.count,d.materialIndex)}let a=t.boundingBox;a!==null&&(this.boundingBox=a.clone());let l=t.boundingSphere;return l!==null&&(this.boundingSphere=l.clone()),this.drawRange.start=t.drawRange.start,this.drawRange.count=t.drawRange.count,this.userData=t.userData,this._transformed=t._transformed,this}dispose(){this.dispatchEvent({type:"dispose"})}};var ih=new Y,_m=new Y,xm=new ce,bn=class{constructor(t=new Y(1,0,0),e=0){this.isPlane=!0,this.normal=t,this.constant=e}set(t,e){return this.normal.copy(t),this.constant=e,this}setComponents(t,e,i,s){return this.normal.set(t,e,i),this.constant=s,this}setFromNormalAndCoplanarPoint(t,e){return this.normal.copy(t),this.constant=-e.dot(this.normal),this}setFromCoplanarPoints(t,e,i){let s=ih.subVectors(i,e).cross(_m.subVectors(t,e)).normalize();return this.setFromNormalAndCoplanarPoint(s,t),this}copy(t){return this.normal.copy(t.normal),this.constant=t.constant,this}normalize(){let t=1/this.normal.length();return this.normal.multiplyScalar(t),this.constant*=t,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(t){return this.normal.dot(t)+this.constant}distanceToSphere(t){return this.distanceToPoint(t.center)-t.radius}projectPoint(t,e){return e.copy(t).addScaledVector(this.normal,-this.distanceToPoint(t))}intersectLine(t,e,i=!0){let s=t.delta(ih),r=this.normal.dot(s);if(r===0)return this.distanceToPoint(t.start)===0?e.copy(t.start):null;let o=-(t.start.dot(this.normal)+this.constant)/r;return i===!0&&(o<0||o>1)?null:e.copy(t.start).addScaledVector(s,o)}intersectsLine(t){let e=this.distanceToPoint(t.start),i=this.distanceToPoint(t.end);return e<0&&i>0||i<0&&e>0}intersectsBox(t){return t.intersectsPlane(this)}intersectsSphere(t){return t.intersectsPlane(this)}coplanarPoint(t){return t.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(t,e){let i=e||xm.getNormalMatrix(t),s=this.coplanarPoint(ih).applyMatrix4(t),r=this.normal.applyMatrix3(i).normalize();return this.constant=-s.dot(r),this}translate(t){return this.constant-=t.dot(this.normal),this}equals(t){return t.normal.equals(this.normal)&&t.constant===this.constant}clone(){return new this.constructor().copy(this)}toJSON(){return{normal:this.normal.toArray(),constant:this.constant}}fromJSON(t){return this.normal.fromArray(t.normal),this.constant=t.constant,this}},ym=0,vi=class extends ei{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:ym++}),this.uuid=mr(),this.name="",this.type="Material",this.blending=fr,this.side=Ki,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Ah,this.blendDst=Rh,this.blendEquation=ws,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new fe(0,0,0),this.blendAlpha=0,this.depthFunc=nr,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=td,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Ca,this.stencilZFail=Ca,this.stencilZPass=Ca,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(t){this._alphaTest>0!=t>0&&this.version++,this._alphaTest=t}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(t){if(t!==void 0)for(let e in t){let i=t[e];if(i===void 0){ee(`Material: parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){ee(`Material: '${e}' is not a property of THREE.${this.type}.`);continue}s&&s.isColor?s.set(i):s&&s.isVector2&&i&&i.isVector2||s&&s.isEuler&&i&&i.isEuler||s&&s.isVector3&&i&&i.isVector3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";e&&(t={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,i.blending=this.blending,i.side=this.side,i.shadowSide=this.shadowSide,i.vertexColors=this.vertexColors,i.opacity=this.opacity,i.transparent=this.transparent,i.blendSrc=this.blendSrc,i.blendDst=this.blendDst,i.blendEquation=this.blendEquation,i.blendSrcAlpha=this.blendSrcAlpha,i.blendDstAlpha=this.blendDstAlpha,i.blendEquationAlpha=this.blendEquationAlpha,i.blendColor=this.blendColor.getHex(),i.blendAlpha=this.blendAlpha,i.depthFunc=this.depthFunc,i.depthTest=this.depthTest,i.depthWrite=this.depthWrite,i.colorWrite=this.colorWrite,i.clipIntersection=this.clipIntersection,i.clipShadows=this.clipShadows,i.stencilWriteMask=this.stencilWriteMask,i.stencilFunc=this.stencilFunc,i.stencilRef=this.stencilRef,i.stencilFuncMask=this.stencilFuncMask,i.stencilFail=this.stencilFail,i.stencilZFail=this.stencilZFail,i.stencilZPass=this.stencilZPass,i.stencilWrite=this.stencilWrite,i.polygonOffset=this.polygonOffset,i.polygonOffsetFactor=this.polygonOffsetFactor,i.polygonOffsetUnits=this.polygonOffsetUnits,i.dithering=this.dithering,i.alphaTest=this.alphaTest,i.alphaHash=this.alphaHash,i.alphaToCoverage=this.alphaToCoverage,i.premultipliedAlpha=this.premultipliedAlpha,i.forceSinglePass=this.forceSinglePass,i.allowOverride=this.allowOverride,i.visible=this.visible,i.toneMapped=this.toneMapped,i.name=this.name,this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.diffuseRoughness!==void 0&&(i.diffuseRoughness=this.diffuseRoughness),this.diffuseRoughnessMap&&this.diffuseRoughnessMap.isTexture&&(i.diffuseRoughnessMap=this.diffuseRoughnessMap.toJSON(t).uuid),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(t).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(t).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(t).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(t).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(t).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.retroreflectivity!==void 0&&(i.retroreflectivity=this.retroreflectivity),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessMinimum!==void 0&&(i.iridescenceThicknessMinimum=this.iridescenceThicknessMinimum),this.iridescenceThicknessMaximum!==void 0&&(i.iridescenceThicknessMaximum=this.iridescenceThicknessMaximum),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(t).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(t).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(t).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(t).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(t).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(t).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(t).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(t).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(t).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(t).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(t).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(t).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(t).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(t).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(t).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(t).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(t).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(t).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(t).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(t).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(t).uuid),this.attenuationDistance!==void 0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),Array.isArray(this.clippingPlanes)&&this.clippingPlanes.length>0&&(i.clippingPlanes=this.clippingPlanes.map(r=>r.toJSON())),this.rotation!==void 0&&(i.rotation=this.rotation),this.depthPacking!==void 0&&(i.depthPacking=this.depthPacking),this.linewidth!==void 0&&(i.linewidth=this.linewidth),this.linecap!==void 0&&(i.linecap=this.linecap),this.linejoin!==void 0&&(i.linejoin=this.linejoin),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.wireframe!==void 0&&(i.wireframe=this.wireframe),this.wireframeLinewidth!==void 0&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!==void 0&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!==void 0&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading!==void 0&&(i.flatShading=this.flatShading),this.fog!==void 0&&(i.fog=this.fog),Object.keys(this.userData).length>0&&(i.userData=this.userData);function s(r){let o=[];for(let a in r){let l=r[a];delete l.metadata,o.push(l)}return o}if(e){let r=s(t.textures),o=s(t.images);r.length>0&&(i.textures=r),o.length>0&&(i.images=o)}return i}fromJSON(t,e){if(t.uuid!==void 0&&(this.uuid=t.uuid),t.name!==void 0&&(this.name=t.name),t.color!==void 0&&this.color!==void 0&&this.color.setHex(t.color),t.roughness!==void 0&&(this.roughness=t.roughness),t.metalness!==void 0&&(this.metalness=t.metalness),t.sheen!==void 0&&(this.sheen=t.sheen),t.sheenColor!==void 0&&(this.sheenColor=new fe().setHex(t.sheenColor)),t.sheenRoughness!==void 0&&(this.sheenRoughness=t.sheenRoughness),t.emissive!==void 0&&this.emissive!==void 0&&this.emissive.setHex(t.emissive),t.specular!==void 0&&this.specular!==void 0&&this.specular.setHex(t.specular),t.specularIntensity!==void 0&&(this.specularIntensity=t.specularIntensity),t.specularColor!==void 0&&this.specularColor!==void 0&&this.specularColor.setHex(t.specularColor),t.shininess!==void 0&&(this.shininess=t.shininess),t.clearcoat!==void 0&&(this.clearcoat=t.clearcoat),t.clearcoatRoughness!==void 0&&(this.clearcoatRoughness=t.clearcoatRoughness),t.diffuseRoughness!==void 0&&(this.diffuseRoughness=t.diffuseRoughness),t.dispersion!==void 0&&(this.dispersion=t.dispersion),t.retroreflectivity!==void 0&&(this.retroreflectivity=t.retroreflectivity),t.iridescence!==void 0&&(this.iridescence=t.iridescence),t.iridescenceIOR!==void 0&&(this.iridescenceIOR=t.iridescenceIOR),t.iridescenceThicknessMinimum!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum),t.iridescenceThicknessMaximum!==void 0&&(this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum),t.iridescenceThicknessRange!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessRange[0],this.iridescenceThicknessMaximum=t.iridescenceThicknessRange[1]),t.transmission!==void 0&&(this.transmission=t.transmission),t.thickness!==void 0&&(this.thickness=t.thickness),t.attenuationDistance!==void 0&&(this.attenuationDistance=t.attenuationDistance),t.attenuationColor!==void 0&&this.attenuationColor!==void 0&&this.attenuationColor.setHex(t.attenuationColor),t.anisotropy!==void 0&&(this.anisotropy=t.anisotropy),t.anisotropyRotation!==void 0&&(this.anisotropyRotation=t.anisotropyRotation),t.fog!==void 0&&(this.fog=t.fog),t.flatShading!==void 0&&(this.flatShading=t.flatShading),t.blending!==void 0&&(this.blending=t.blending),t.combine!==void 0&&(this.combine=t.combine),t.side!==void 0&&(this.side=t.side),t.shadowSide!==void 0&&(this.shadowSide=t.shadowSide),t.opacity!==void 0&&(this.opacity=t.opacity),t.transparent!==void 0&&(this.transparent=t.transparent),t.alphaTest!==void 0&&(this.alphaTest=t.alphaTest),t.alphaHash!==void 0&&(this.alphaHash=t.alphaHash),t.depthFunc!==void 0&&(this.depthFunc=t.depthFunc),t.depthTest!==void 0&&(this.depthTest=t.depthTest),t.depthWrite!==void 0&&(this.depthWrite=t.depthWrite),t.colorWrite!==void 0&&(this.colorWrite=t.colorWrite),t.clippingPlanes!==void 0&&(this.clippingPlanes=t.clippingPlanes.map(i=>new bn().fromJSON(i))),t.clipIntersection!==void 0&&(this.clipIntersection=t.clipIntersection),t.clipShadows!==void 0&&(this.clipShadows=t.clipShadows),t.depthPacking!==void 0&&(this.depthPacking=t.depthPacking),t.blendSrc!==void 0&&(this.blendSrc=t.blendSrc),t.blendDst!==void 0&&(this.blendDst=t.blendDst),t.blendEquation!==void 0&&(this.blendEquation=t.blendEquation),t.blendSrcAlpha!==void 0&&(this.blendSrcAlpha=t.blendSrcAlpha),t.blendDstAlpha!==void 0&&(this.blendDstAlpha=t.blendDstAlpha),t.blendEquationAlpha!==void 0&&(this.blendEquationAlpha=t.blendEquationAlpha),t.blendColor!==void 0&&this.blendColor!==void 0&&this.blendColor.setHex(t.blendColor),t.blendAlpha!==void 0&&(this.blendAlpha=t.blendAlpha),t.stencilWriteMask!==void 0&&(this.stencilWriteMask=t.stencilWriteMask),t.stencilFunc!==void 0&&(this.stencilFunc=t.stencilFunc),t.stencilRef!==void 0&&(this.stencilRef=t.stencilRef),t.stencilFuncMask!==void 0&&(this.stencilFuncMask=t.stencilFuncMask),t.stencilFail!==void 0&&(this.stencilFail=t.stencilFail),t.stencilZFail!==void 0&&(this.stencilZFail=t.stencilZFail),t.stencilZPass!==void 0&&(this.stencilZPass=t.stencilZPass),t.stencilWrite!==void 0&&(this.stencilWrite=t.stencilWrite),t.wireframe!==void 0&&(this.wireframe=t.wireframe),t.wireframeLinewidth!==void 0&&(this.wireframeLinewidth=t.wireframeLinewidth),t.wireframeLinecap!==void 0&&(this.wireframeLinecap=t.wireframeLinecap),t.wireframeLinejoin!==void 0&&(this.wireframeLinejoin=t.wireframeLinejoin),t.rotation!==void 0&&(this.rotation=t.rotation),t.linewidth!==void 0&&(this.linewidth=t.linewidth),t.linecap!==void 0&&(this.linecap=t.linecap),t.linejoin!==void 0&&(this.linejoin=t.linejoin),t.dashSize!==void 0&&(this.dashSize=t.dashSize),t.gapSize!==void 0&&(this.gapSize=t.gapSize),t.scale!==void 0&&(this.scale=t.scale),t.polygonOffset!==void 0&&(this.polygonOffset=t.polygonOffset),t.polygonOffsetFactor!==void 0&&(this.polygonOffsetFactor=t.polygonOffsetFactor),t.polygonOffsetUnits!==void 0&&(this.polygonOffsetUnits=t.polygonOffsetUnits),t.dithering!==void 0&&(this.dithering=t.dithering),t.alphaToCoverage!==void 0&&(this.alphaToCoverage=t.alphaToCoverage),t.premultipliedAlpha!==void 0&&(this.premultipliedAlpha=t.premultipliedAlpha),t.forceSinglePass!==void 0&&(this.forceSinglePass=t.forceSinglePass),t.allowOverride!==void 0&&(this.allowOverride=t.allowOverride),t.visible!==void 0&&(this.visible=t.visible),t.toneMapped!==void 0&&(this.toneMapped=t.toneMapped),t.userData!==void 0&&(this.userData=t.userData),t.vertexColors!==void 0&&(typeof t.vertexColors=="number"?this.vertexColors=t.vertexColors>0:this.vertexColors=t.vertexColors),t.size!==void 0&&(this.size=t.size),t.sizeAttenuation!==void 0&&(this.sizeAttenuation=t.sizeAttenuation),t.map!==void 0&&(this.map=e[t.map]||null),t.matcap!==void 0&&(this.matcap=e[t.matcap]||null),t.alphaMap!==void 0&&(this.alphaMap=e[t.alphaMap]||null),t.bumpMap!==void 0&&(this.bumpMap=e[t.bumpMap]||null),t.bumpScale!==void 0&&(this.bumpScale=t.bumpScale),t.normalMap!==void 0&&(this.normalMap=e[t.normalMap]||null),t.normalMapType!==void 0&&(this.normalMapType=t.normalMapType),t.normalScale!==void 0){let i=t.normalScale;Array.isArray(i)===!1&&(i=[i,i]),this.normalScale=new Mt().fromArray(i)}return t.displacementMap!==void 0&&(this.displacementMap=e[t.displacementMap]||null),t.displacementScale!==void 0&&(this.displacementScale=t.displacementScale),t.displacementBias!==void 0&&(this.displacementBias=t.displacementBias),t.roughnessMap!==void 0&&(this.roughnessMap=e[t.roughnessMap]||null),t.metalnessMap!==void 0&&(this.metalnessMap=e[t.metalnessMap]||null),t.emissiveMap!==void 0&&(this.emissiveMap=e[t.emissiveMap]||null),t.emissiveIntensity!==void 0&&(this.emissiveIntensity=t.emissiveIntensity),t.specularMap!==void 0&&(this.specularMap=e[t.specularMap]||null),t.specularIntensityMap!==void 0&&(this.specularIntensityMap=e[t.specularIntensityMap]||null),t.specularColorMap!==void 0&&(this.specularColorMap=e[t.specularColorMap]||null),t.envMap!==void 0&&(this.envMap=e[t.envMap]||null),t.envMapRotation!==void 0&&this.envMapRotation.fromArray(t.envMapRotation),t.envMapIntensity!==void 0&&(this.envMapIntensity=t.envMapIntensity),t.reflectivity!==void 0&&(this.reflectivity=t.reflectivity),t.refractionRatio!==void 0&&(this.refractionRatio=t.refractionRatio),t.lightMap!==void 0&&(this.lightMap=e[t.lightMap]||null),t.lightMapIntensity!==void 0&&(this.lightMapIntensity=t.lightMapIntensity),t.aoMap!==void 0&&(this.aoMap=e[t.aoMap]||null),t.aoMapIntensity!==void 0&&(this.aoMapIntensity=t.aoMapIntensity),t.gradientMap!==void 0&&(this.gradientMap=e[t.gradientMap]||null),t.clearcoatMap!==void 0&&(this.clearcoatMap=e[t.clearcoatMap]||null),t.clearcoatRoughnessMap!==void 0&&(this.clearcoatRoughnessMap=e[t.clearcoatRoughnessMap]||null),t.clearcoatNormalMap!==void 0&&(this.clearcoatNormalMap=e[t.clearcoatNormalMap]||null),t.clearcoatNormalScale!==void 0&&(this.clearcoatNormalScale=new Mt().fromArray(t.clearcoatNormalScale)),t.diffuseRoughnessMap!==void 0&&(this.diffuseRoughnessMap=e[t.diffuseRoughnessMap]||null),t.iridescenceMap!==void 0&&(this.iridescenceMap=e[t.iridescenceMap]||null),t.iridescenceThicknessMap!==void 0&&(this.iridescenceThicknessMap=e[t.iridescenceThicknessMap]||null),t.transmissionMap!==void 0&&(this.transmissionMap=e[t.transmissionMap]||null),t.thicknessMap!==void 0&&(this.thicknessMap=e[t.thicknessMap]||null),t.anisotropyMap!==void 0&&(this.anisotropyMap=e[t.anisotropyMap]||null),t.sheenColorMap!==void 0&&(this.sheenColorMap=e[t.sheenColorMap]||null),t.sheenRoughnessMap!==void 0&&(this.sheenRoughnessMap=e[t.sheenRoughnessMap]||null),this}clone(){return new this.constructor().copy(this)}copy(t){this.name=t.name,this.blending=t.blending,this.side=t.side,this.vertexColors=t.vertexColors,this.opacity=t.opacity,this.transparent=t.transparent,this.blendSrc=t.blendSrc,this.blendDst=t.blendDst,this.blendEquation=t.blendEquation,this.blendSrcAlpha=t.blendSrcAlpha,this.blendDstAlpha=t.blendDstAlpha,this.blendEquationAlpha=t.blendEquationAlpha,this.blendColor.copy(t.blendColor),this.blendAlpha=t.blendAlpha,this.depthFunc=t.depthFunc,this.depthTest=t.depthTest,this.depthWrite=t.depthWrite,this.stencilWriteMask=t.stencilWriteMask,this.stencilFunc=t.stencilFunc,this.stencilRef=t.stencilRef,this.stencilFuncMask=t.stencilFuncMask,this.stencilFail=t.stencilFail,this.stencilZFail=t.stencilZFail,this.stencilZPass=t.stencilZPass,this.stencilWrite=t.stencilWrite;let e=t.clippingPlanes,i=null;if(e!==null){let s=e.length;i=new Array(s);for(let r=0;r!==s;++r)i[r]=e[r].clone()}return this.clippingPlanes=i,this.clipIntersection=t.clipIntersection,this.clipShadows=t.clipShadows,this.shadowSide=t.shadowSide,this.colorWrite=t.colorWrite,this.precision=t.precision,this.polygonOffset=t.polygonOffset,this.polygonOffsetFactor=t.polygonOffsetFactor,this.polygonOffsetUnits=t.polygonOffsetUnits,this.dithering=t.dithering,this.alphaTest=t.alphaTest,this.alphaHash=t.alphaHash,this.alphaToCoverage=t.alphaToCoverage,this.premultipliedAlpha=t.premultipliedAlpha,this.forceSinglePass=t.forceSinglePass,this.allowOverride=t.allowOverride,this.visible=t.visible,this.toneMapped=t.toneMapped,this.userData=JSON.parse(JSON.stringify(t.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(t){t===!0&&this.version++}};var gi=new Y,sh=new Y,fa=new Y,da=new Y,Zr=class{constructor(t=new Y,e=new Y(0,0,-1)){this.origin=t,this.direction=e}set(t,e){return this.origin.copy(t),this.direction.copy(e),this}copy(t){return this.origin.copy(t.origin),this.direction.copy(t.direction),this}at(t,e){return e.copy(this.origin).addScaledVector(this.direction,t)}lookAt(t){return this.direction.copy(t).sub(this.origin).normalize(),this}recast(t){return this.origin.copy(this.at(t,gi)),this}closestPointToPoint(t,e){e.subVectors(t,this.origin);let i=e.dot(this.direction);return i<0?e.copy(this.origin):e.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(t){return Math.sqrt(this.distanceSqToPoint(t))}distanceSqToPoint(t){let e=gi.subVectors(t,this.origin).dot(this.direction);return e<0?this.origin.distanceToSquared(t):(gi.copy(this.origin).addScaledVector(this.direction,e),gi.distanceToSquared(t))}distanceSqToSegment(t,e,i,s){sh.copy(t).add(e).multiplyScalar(.5),fa.copy(e).sub(t).normalize(),da.copy(this.origin).sub(sh);let r=t.distanceTo(e)*.5,o=-this.direction.dot(fa),a=da.dot(this.direction),l=-da.dot(fa),c=da.lengthSq(),h=Math.abs(1-o*o),d,u,f,_;if(h>0)if(d=o*l-a,u=o*a-l,_=r*h,d>=0)if(u>=-_)if(u<=_){let M=1/h;d*=M,u*=M,f=d*(d+o*u+2*a)+u*(o*d+u+2*l)+c}else u=r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;else u=-r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;else u<=-_?(d=Math.max(0,-(-o*r+a)),u=d>0?-r:Math.min(Math.max(-r,-l),r),f=-d*d+u*(u+2*l)+c):u<=_?(d=0,u=Math.min(Math.max(-r,-l),r),f=u*(u+2*l)+c):(d=Math.max(0,-(o*r+a)),u=d>0?r:Math.min(Math.max(-r,-l),r),f=-d*d+u*(u+2*l)+c);else u=o>0?-r:r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;return i&&i.copy(this.origin).addScaledVector(this.direction,d),s&&s.copy(sh).addScaledVector(fa,u),f}intersectSphere(t,e){if(t.radius<0)return null;gi.subVectors(t.center,this.origin);let i=gi.dot(this.direction),s=gi.dot(gi)-i*i,r=t.radius*t.radius;if(s>r)return null;let o=Math.sqrt(r-s),a=i-o,l=i+o;return l<0?null:a<0?this.at(l,e):this.at(a,e)}intersectsSphere(t){return t.radius<0?!1:this.distanceSqToPoint(t.center)<=t.radius*t.radius}distanceToPlane(t){let e=t.normal.dot(this.direction);if(e===0)return t.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(t.normal)+t.constant)/e;return i>=0?i:null}intersectPlane(t,e){let i=this.distanceToPlane(t);return i===null?null:this.at(i,e)}intersectsPlane(t){let e=t.distanceToPoint(this.origin);return e===0||t.normal.dot(this.direction)*e<0}intersectBox(t,e){let i,s,r,o,a,l,c=1/this.direction.x,h=1/this.direction.y,d=1/this.direction.z,u=this.origin;return c>=0?(i=(t.min.x-u.x)*c,s=(t.max.x-u.x)*c):(i=(t.max.x-u.x)*c,s=(t.min.x-u.x)*c),h>=0?(r=(t.min.y-u.y)*h,o=(t.max.y-u.y)*h):(r=(t.max.y-u.y)*h,o=(t.min.y-u.y)*h),i>o||r>s||((r>i||isNaN(i))&&(i=r),(o<s||isNaN(s))&&(s=o),d>=0?(a=(t.min.z-u.z)*d,l=(t.max.z-u.z)*d):(a=(t.max.z-u.z)*d,l=(t.min.z-u.z)*d),i>l||a>s)||((a>i||i!==i)&&(i=a),(l<s||s!==s)&&(s=l),s<0)?null:this.at(i>=0?i:s,e)}intersectsBox(t){return this.intersectBox(t,gi)!==null}intersectTriangle(t,e,i,s,r){let o=this.origin,a=this.direction,l=a.x,c=a.y,h=a.z,d=t.x-o.x,u=t.y-o.y,f=t.z-o.z,_=e.x-o.x,M=e.y-o.y,m=e.z-o.z,g=i.x-o.x,x=i.y-o.y,w=i.z-o.z,v=Math.abs(l),R=Math.abs(c),T=Math.abs(h),p,y,E,A,C,O,H,U,N,F,L,q;if(v>=R&&v>=T?(E=l,O=d,N=_,q=g,l>=0?(p=c,y=h,A=u,C=f,H=M,U=m,F=x,L=w):(p=h,y=c,A=f,C=u,H=m,U=M,F=w,L=x)):R>=T?(E=c,O=u,N=M,q=x,c>=0?(p=h,y=l,A=f,C=d,H=m,U=_,F=w,L=g):(p=l,y=h,A=d,C=f,H=_,U=m,F=g,L=w)):(E=h,O=f,N=m,q=w,h>=0?(p=l,y=c,A=d,C=u,H=_,U=M,F=g,L=x):(p=c,y=l,A=u,C=d,H=M,U=_,F=x,L=g)),E===0)return null;let X=p/E,tt=y/E,ht=1/E,St=A-X*O,Ft=C-tt*O,J=H-X*N,Pt=U-tt*N,Dt=F-X*q,Ht=L-tt*q,Rt=Dt*Pt-Ht*J,Yt=St*Ht-Ft*Dt,ye=J*Ft-Pt*St;if(s){if(Rt<0||Yt<0||ye<0)return null}else if((Rt<0||Yt<0||ye<0)&&(Rt>0||Yt>0||ye>0))return null;let Jt=Rt+Yt+ye;if(Jt===0)return null;let oe=ht*(Rt*O+Yt*N+ye*q);return(Jt>0?oe<0:oe>0)?null:this.at(oe/Jt,r)}applyMatrix4(t){return this.origin.applyMatrix4(t),this.direction.transformDirection(t),this}equals(t){return t.origin.equals(this.origin)&&t.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Mi=class extends vi{constructor(t){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new fe(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new Un,this.combine=ul,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.fog=t.fog,this}},af=new Ie,ds=new Zr,pa=new Wi,lf=new Y,ma=new Y,ga=new Y,_a=new Y,rh=new Y,xa=new Y,cf=new Y,ya=new Y,Se=class extends qe{constructor(t=new en,e=new Mi){super(),this.isMesh=!0,this.type="Mesh",this.geometry=t,this.material=e,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(t,e){return super.copy(t,e),t.morphTargetInfluences!==void 0?this.morphTargetInfluences=t.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,t.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},t.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(t.material)?t.material.slice():t.material,this.geometry=t.geometry,this}updateMorphTargets(){let e=this.geometry.morphAttributes,i=Object.keys(e);if(i.length>0){let s=e[i[0]];if(s!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let r=0,o=s.length;r<o;r++){let a=s[r].name||String(r);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=r}}}}getVertexPosition(t,e){let i=this.geometry,s=i.attributes.position,r=i.morphAttributes.position,o=i.morphTargetsRelative;e.fromBufferAttribute(s,t);let a=this.morphTargetInfluences;if(r&&a){xa.set(0,0,0);for(let l=0,c=r.length;l<c;l++){let h=a[l],d=r[l];h!==0&&(rh.fromBufferAttribute(d,t),o?xa.addScaledVector(rh,h):xa.addScaledVector(rh.sub(e),h))}e.add(xa)}return e}intersectsFrustum(t){return t.intersectsObject(this)}raycast(t,e){let i=this.geometry,s=this.material,r=this.matrixWorld;s!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),pa.copy(i.boundingSphere),pa.applyMatrix4(r),ds.copy(t.ray).recast(t.near),!(pa.containsPoint(ds.origin)===!1&&(ds.intersectSphere(pa,lf)===null||ds.origin.distanceToSquared(lf)>(t.far-t.near)**2))&&(af.copy(r).invert(),ds.copy(t.ray).applyMatrix4(af),!(i.boundingBox!==null&&ds.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(t,e,ds)))}_computeIntersections(t,e,i){let s,r=this.geometry,o=this.material,a=r.index,l=r.attributes.position,c=r.attributes.uv,h=r.attributes.uv1,d=r.attributes.normal,u=r.groups,f=r.drawRange;if(a!==null)if(Array.isArray(o))for(let _=0,M=u.length;_<M;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,f.start),w=Math.min(a.count,Math.min(m.start+m.count,f.start+f.count));for(let v=x,R=w;v<R;v+=3){let T=a.getX(v),p=a.getX(v+1),y=a.getX(v+2);s=va(this,g,t,i,c,h,d,T,p,y),s&&(s.faceIndex=Math.floor(v/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,f.start),M=Math.min(a.count,f.start+f.count);for(let m=_,g=M;m<g;m+=3){let x=a.getX(m),w=a.getX(m+1),v=a.getX(m+2);s=va(this,o,t,i,c,h,d,x,w,v),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}else if(l!==void 0)if(Array.isArray(o))for(let _=0,M=u.length;_<M;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,f.start),w=Math.min(l.count,Math.min(m.start+m.count,f.start+f.count));for(let v=x,R=w;v<R;v+=3){let T=v,p=v+1,y=v+2;s=va(this,g,t,i,c,h,d,T,p,y),s&&(s.faceIndex=Math.floor(v/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,f.start),M=Math.min(l.count,f.start+f.count);for(let m=_,g=M;m<g;m+=3){let x=m,w=m+1,v=m+2;s=va(this,o,t,i,c,h,d,x,w,v),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}}};function vm(n,t,e,i,s,r,o,a){let l;if(t.side===nn?l=i.intersectTriangle(o,r,s,!0,a):l=i.intersectTriangle(s,r,o,t.side===Ki,a),l===null)return null;ya.copy(a),ya.applyMatrix4(n.matrixWorld);let c=e.ray.origin.distanceTo(ya);return c<e.near||c>e.far?null:{distance:c,point:ya.clone(),object:n}}function va(n,t,e,i,s,r,o,a,l,c){n.getVertexPosition(a,ma),n.getVertexPosition(l,ga),n.getVertexPosition(c,_a);let h=vm(n,t,e,i,ma,ga,_a,cf);if(h){let d=new Y;Gi.getBarycoord(cf,ma,ga,_a,d),s&&(h.uv=Gi.getInterpolatedAttribute(s,a,l,c,d,new Mt)),r&&(h.uv1=Gi.getInterpolatedAttribute(r,a,l,c,d,new Mt)),o&&(h.normal=Gi.getInterpolatedAttribute(o,a,l,c,d,new Y),h.normal.dot(i.direction)>0&&h.normal.multiplyScalar(-1));let u={a,b:l,c,normal:new Y,materialIndex:0};Gi.getNormal(ma,ga,_a,u.normal),h.face=u,h.barycoord=d}return h}var Jr=class extends cn{constructor(t=null,e=1,i=1,s,r,o,a,l,c=ze,h=ze,d,u){super(null,o,a,l,c,h,s,r,d,u),this.isDataTexture=!0,this.image={data:t,width:e,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var Kr=class extends Vn{constructor(t,e,i,s=1){super(t,e,i),this.isInstancedBufferAttribute=!0,this.meshPerAttribute=s}copy(t){return super.copy(t),this.meshPerAttribute=t.meshPerAttribute,this}toJSON(){let t=super.toJSON();return t.meshPerAttribute=this.meshPerAttribute,t.isInstancedBufferAttribute=!0,t}},Ks=new Ie,hf=new Ie,Ma=[],uf=new ni,Mm=new Ie,Or=new Se,Br=new Wi,_s=class extends Se{constructor(t,e,i){super(t,e),this.isInstancedMesh=!0,this.instanceMatrix=new Kr(new Float32Array(i*16),16),this.instanceColor=null,this.morphTexture=null,this.count=i,this.boundingBox=null,this.boundingSphere=null;for(let s=0;s<i;s++)this.setMatrixAt(s,Mm)}computeBoundingBox(){let t=this.geometry,e=this.count;this.boundingBox===null&&(this.boundingBox=new ni),t.boundingBox===null&&t.computeBoundingBox(),this.boundingBox.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,Ks),uf.copy(t.boundingBox).applyMatrix4(Ks),this.boundingBox.union(uf)}computeBoundingSphere(){let t=this.geometry,e=this.count;this.boundingSphere===null&&(this.boundingSphere=new Wi),t.boundingSphere===null&&t.computeBoundingSphere(),this.boundingSphere.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,Ks),Br.copy(t.boundingSphere).applyMatrix4(Ks),this.boundingSphere.union(Br)}copy(t,e){return super.copy(t,e),this.instanceMatrix.copy(t.instanceMatrix),this.morphTexture=t.morphTexture!==null?t.morphTexture.clone():null,this.instanceColor=t.instanceColor!==null?t.instanceColor.clone():null,this.count=t.count,this.boundingBox=t.boundingBox!==null?t.boundingBox.clone():null,this.boundingSphere=t.boundingSphere!==null?t.boundingSphere.clone():null,this}getColorAt(t,e){return this.instanceColor===null?e.setRGB(1,1,1):e.fromArray(this.instanceColor.array,t*3)}getMatrixAt(t,e){return e.fromArray(this.instanceMatrix.array,t*16)}getMorphAt(t,e){let i=e.morphTargetInfluences,s=this.morphTexture.source.data.data,r=i.length+1,o=t*r+1;for(let a=0;a<i.length;a++)i[a]=s[o+a]}raycast(t,e){let i=this.matrixWorld,s=this.count;if(Or.geometry=this.geometry,Or.material=this.material,Or.material!==void 0&&(this.boundingSphere===null&&this.computeBoundingSphere(),Br.copy(this.boundingSphere),Br.applyMatrix4(i),t.ray.intersectsSphere(Br)!==!1))for(let r=0;r<s;r++){this.getMatrixAt(r,Ks),hf.multiplyMatrices(i,Ks),Or.matrixWorld=hf,Or.raycast(t,Ma);for(let o=0,a=Ma.length;o<a;o++){let l=Ma[o];l.instanceId=r,l.object=this,e.push(l)}Ma.length=0}}setColorAt(t,e){return this.instanceColor===null&&(this.instanceColor=new Kr(new Float32Array(this.instanceMatrix.count*3).fill(1),3)),e.toArray(this.instanceColor.array,t*3),this}setMatrixAt(t,e){return e.toArray(this.instanceMatrix.array,t*16),this}setMorphAt(t,e){let i=e.morphTargetInfluences,s=i.length+1;this.morphTexture===null&&(this.morphTexture=new Jr(new Float32Array(s*this.count),s,this.count,xl,On));let r=this.morphTexture.source.data.data,o=0;for(let c=0;c<i.length;c++)o+=i[c];let a=this.geometry.morphTargetsRelative?1:1-o,l=s*t;return r[l]=a,r.set(i,l+1),this}updateMorphTargets(){}dispose(){super.dispose(),this.instanceMatrix.dispose(),this.instanceColor!==null&&this.instanceColor.dispose(),this.morphTexture!==null&&(this.morphTexture.dispose(),this.morphTexture=null)}},ps=new Wi,Sm=new Mt(.5,.5),Sa=new Y,Xi=class{constructor(t=new bn,e=new bn,i=new bn,s=new bn,r=new bn,o=new bn){this.planes=[t,e,i,s,r,o]}set(t,e,i,s,r,o){let a=this.planes;return a[0].copy(t),a[1].copy(e),a[2].copy(i),a[3].copy(s),a[4].copy(r),a[5].copy(o),this}copy(t){let e=this.planes;for(let i=0;i<6;i++)e[i].copy(t.planes[i]);return this}setFromProjectionMatrix(t,e=Nn,i=!1){let s=this.planes,r=t.elements,o=r[0],a=r[1],l=r[2],c=r[3],h=r[4],d=r[5],u=r[6],f=r[7],_=r[8],M=r[9],m=r[10],g=r[11],x=r[12],w=r[13],v=r[14],R=r[15];if(s[0].setComponents(c-o,f-h,g-_,R-x).normalize(),s[1].setComponents(c+o,f+h,g+_,R+x).normalize(),s[2].setComponents(c+a,f+d,g+M,R+w).normalize(),s[3].setComponents(c-a,f-d,g-M,R-w).normalize(),i)s[4].setComponents(l,u,m,v).normalize(),s[5].setComponents(c-l,f-u,g-m,R-v).normalize();else if(s[4].setComponents(c-l,f-u,g-m,R-v).normalize(),e===Nn)s[5].setComponents(c+l,f+u,g+m,R+v).normalize();else if(e===sr)s[5].setComponents(l,u,m,v).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+e);return this}intersectsObject(t){if(t.boundingSphere!==void 0)t.boundingSphere===null&&t.computeBoundingSphere(),ps.copy(t.boundingSphere).applyMatrix4(t.matrixWorld);else{let e=t.geometry;e.boundingSphere===null&&e.computeBoundingSphere(),ps.copy(e.boundingSphere).applyMatrix4(t.matrixWorld)}return this.intersectsSphere(ps)}intersectsSprite(t){ps.center.set(0,0,0);let e=Sm.distanceTo(t.center);return ps.radius=.7071067811865476+e,ps.applyMatrix4(t.matrixWorld),this.intersectsSphere(ps)}intersectsSphere(t){let e=this.planes,i=t.center,s=-t.radius;for(let r=0;r<6;r++)if(e[r].distanceToPoint(i)<s)return!1;return!0}intersectsBox(t){let e=this.planes;for(let i=0;i<6;i++){let s=e[i];if(Sa.x=s.normal.x>0?t.max.x:t.min.x,Sa.y=s.normal.y>0?t.max.y:t.min.y,Sa.z=s.normal.z>0?t.max.z:t.min.z,s.distanceToPoint(Sa)<0)return!1}return!0}containsPoint(t){let e=this.planes;for(let i=0;i<6;i++)if(e[i].distanceToPoint(t)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}},ff=new Ie,Va=class n{constructor(){this.coordinateSystem=Nn,this._frustums=[],this._count=0}setFromArrayCamera(t){let e=t.cameras,i=this._frustums;for(let s=0;s<e.length;s++){let r=e[s];ff.multiplyMatrices(r.projectionMatrix,r.matrixWorldInverse),i[s]===void 0&&(i[s]=new Xi),i[s].setFromProjectionMatrix(ff,r.coordinateSystem,r.reversedDepth)}return this._count=e.length,this}getFrustum(t){return this._frustums[t]}intersectsObject(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsObject(t))return!0;return!1}intersectsSprite(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSprite(t))return!0;return!1}intersectsSphere(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSphere(t))return!0;return!1}intersectsBox(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsBox(t))return!0;return!1}containsPoint(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].containsPoint(t))return!0;return!1}copy(t){this.coordinateSystem=t.coordinateSystem;let e=this._frustums,i=t._frustums;for(let s=0;s<t._count;s++)e[s]===void 0&&(e[s]=new Xi),e[s].copy(i[s]);return this._count=t._count,this}clone(){return new n().copy(this)}};var Qr=class extends cn{constructor(t,e){super({width:t,height:e}),this.isFramebufferTexture=!0,this.magFilter=ze,this.minFilter=ze,this.generateMipmaps=!1,this.needsUpdate=!0}copy(t){return super.copy(t),this.source=new gs(Object.assign({},t.image)),this}};var jr=class extends cn{constructor(t=[],e=Ts,i,s,r,o,a,l,c,h){super(t,e,i,s,r,o,a,l,c,h),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(t){this.image=t}},xs=class extends cn{constructor(t,e,i,s,r,o,a,l,c){super(t,e,i,s,r,o,a,l,c),this.isCanvasTexture=!0,this.needsUpdate=!0}};var Si=class extends cn{constructor(t,e,i=Xn,s,r,o,a=ze,l=ze,c,h=yi,d=1){if(h!==yi&&h!==Ei)throw new Error("THREE.DepthTexture: format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let u={width:t,height:e,depth:d};super(u,s,r,o,a,l,h,i,c),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(t){return super.copy(t),this.source=new gs(Object.assign({},t.image)),this.compareFunction=t.compareFunction,this}toJSON(t){let e=super.toJSON(t);return e.compareFunction=this.compareFunction,e}},to=class extends Si{constructor(t,e=Xn,i=Ts,s,r,o=ze,a=ze,l,c=yi){let h={width:t,height:t,depth:1},d=[h,h,h,h,h,h];super(t,t,e,i,s,r,o,a,l,c),this.image=d,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(t){this.image=t}},eo=class extends cn{constructor(t=null){super(),this.sourceTexture=t,this.isExternalTexture=!0}copy(t){return super.copy(t),this.sourceTexture=t.sourceTexture,this}},Wn=class n extends en{constructor(t=1,e=1,i=1,s=1,r=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:t,height:e,depth:i,widthSegments:s,heightSegments:r,depthSegments:o};let a=this;s=Math.floor(s),r=Math.floor(r),o=Math.floor(o);let l=[],c=[],h=[],d=[],u=0,f=0;_("z","y","x",-1,-1,i,e,t,o,r,0),_("z","y","x",1,-1,i,e,-t,o,r,1),_("x","z","y",1,1,t,i,e,s,o,2),_("x","z","y",1,-1,t,i,-e,s,o,3),_("x","y","z",1,-1,t,e,i,s,r,4),_("x","y","z",-1,-1,t,e,-i,s,r,5),this.setIndex(l),this.setAttribute("position",new Me(c,3)),this.setAttribute("normal",new Me(h,3)),this.setAttribute("uv",new Me(d,2));function _(M,m,g,x,w,v,R,T,p,y,E){let A=v/p,C=R/y,O=v/2,H=R/2,U=T/2,N=p+1,F=y+1,L=0,q=0,X=new Y;for(let tt=0;tt<F;tt++){let ht=tt*C-H;for(let St=0;St<N;St++){let Ft=St*A-O;X[M]=Ft*x,X[m]=ht*w,X[g]=U,c.push(X.x,X.y,X.z),X[M]=0,X[m]=0,X[g]=T>0?1:-1,h.push(X.x,X.y,X.z),d.push(St/p),d.push(1-tt/y),L+=1}}for(let tt=0;tt<y;tt++)for(let ht=0;ht<p;ht++){let St=u+ht+N*tt,Ft=u+ht+N*(tt+1),J=u+(ht+1)+N*(tt+1),Pt=u+(ht+1)+N*tt;l.push(St,Ft,Pt),l.push(Ft,J,Pt),q+=6}a.addGroup(f,q,E),f+=q,u+=L}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.depth,t.widthSegments,t.heightSegments,t.depthSegments)}};var ys=class n extends en{constructor(t=1,e=32,i=0,s=Math.PI*2){super(),this.type="CircleGeometry",this.parameters={radius:t,segments:e,thetaStart:i,thetaLength:s},e=Math.max(3,e);let r=[],o=[],a=[],l=[],c=new Y,h=new Mt;o.push(0,0,0),a.push(0,0,1),l.push(.5,.5);for(let d=0,u=3;d<=e;d++,u+=3){let f=i+d/e*s;c.x=t*Math.cos(f),c.y=t*Math.sin(f),o.push(c.x,c.y,c.z),a.push(0,0,1),h.x=(o[u]/t+1)/2,h.y=(o[u+1]/t+1)/2,l.push(h.x,h.y)}for(let d=1;d<=e;d++)r.push(d,d+1,0);this.setIndex(r),this.setAttribute("position",new Me(o,3)),this.setAttribute("normal",new Me(a,3)),this.setAttribute("uv",new Me(l,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.segments,t.thetaStart,t.thetaLength)}},no=class n extends en{constructor(t=1,e=1,i=1,s=32,r=1,o=!1,a=0,l=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:t,radiusBottom:e,height:i,radialSegments:s,heightSegments:r,openEnded:o,thetaStart:a,thetaLength:l};let c=this;s=Math.floor(s),r=Math.floor(r);let h=[],d=[],u=[],f=[],_=0,M=[],m=i/2,g=0;x(),o===!1&&(t>0&&w(!0),e>0&&w(!1)),this.setIndex(h),this.setAttribute("position",new Me(d,3)),this.setAttribute("normal",new Me(u,3)),this.setAttribute("uv",new Me(f,2));function x(){let v=new Y,R=new Y,T=0,p=(e-t)/i;for(let y=0;y<=r;y++){let E=[],A=y/r,C=A*(e-t)+t;for(let O=0;O<=s;O++){let H=O/s,U=H*l+a,N=Math.sin(U),F=Math.cos(U);R.x=C*N,R.y=-A*i+m,R.z=C*F,d.push(R.x,R.y,R.z),v.set(N,p,F).normalize(),u.push(v.x,v.y,v.z),f.push(H,1-A),E.push(_++)}M.push(E)}for(let y=0;y<s;y++)for(let E=0;E<r;E++){let A=M[E][y],C=M[E+1][y],O=M[E+1][y+1],H=M[E][y+1];(t>0||E!==0)&&(h.push(A,C,H),T+=3),(e>0||E!==r-1)&&(h.push(C,O,H),T+=3)}c.addGroup(g,T,0),g+=T}function w(v){let R=_,T=new Mt,p=new Y,y=0,E=v===!0?t:e,A=v===!0?1:-1;for(let O=1;O<=s;O++)d.push(0,m*A,0),u.push(0,A,0),f.push(.5,.5),_++;let C=_;for(let O=0;O<=s;O++){let U=O/s*l+a,N=Math.cos(U),F=Math.sin(U);p.x=E*F,p.y=m*A,p.z=E*N,d.push(p.x,p.y,p.z),u.push(0,A,0),T.x=N*.5+.5,T.y=F*.5*A+.5,f.push(T.x,T.y),_++}for(let O=0;O<s;O++){let H=R+O,U=C+O;v===!0?h.push(U,U+1,H):h.push(U+1,U,H),y+=3}c.addGroup(g,y,v===!0?1:2),g+=y}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radiusTop,t.radiusBottom,t.height,t.radialSegments,t.heightSegments,t.openEnded,t.thetaStart,t.thetaLength)}};var Tn=class{constructor(){this.type="Curve",this.arcLengthDivisions=200,this.needsUpdate=!1,this.cacheArcLengths=null}getPoint(){ee("Curve: .getPoint() not implemented.")}getPointAt(t,e){let i=this.getUtoTmapping(t);return this.getPoint(i,e)}getPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return e}getSpacedPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPointAt(i/t));return e}getLength(){let t=this.getLengths();return t[t.length-1]}getLengths(t=this.arcLengthDivisions){if(this.cacheArcLengths&&this.cacheArcLengths.length===t+1&&!this.needsUpdate)return this.cacheArcLengths;this.needsUpdate=!1;let e=[],i,s=this.getPoint(0),r=0;e.push(0);for(let o=1;o<=t;o++)i=this.getPoint(o/t),r+=i.distanceTo(s),e.push(r),s=i;return this.cacheArcLengths=e,e}updateArcLengths(){this.needsUpdate=!0,this.getLengths()}getUtoTmapping(t,e=null){let i=this.getLengths(),s=0,r=i.length,o;e?o=e:o=t*i[r-1];let a=0,l=r-1,c;for(;a<=l;)if(s=Math.floor(a+(l-a)/2),c=i[s]-o,c<0)a=s+1;else if(c>0)l=s-1;else{l=s;break}if(s=l,i[s]===o)return s/(r-1);let h=i[s],u=i[s+1]-h,f=(o-h)/u;return(s+f)/(r-1)}getTangent(t,e){let s=t-1e-4,r=t+1e-4;s<0&&(s=0),r>1&&(r=1);let o=this.getPoint(s),a=this.getPoint(r),l=e||(o.isVector2?new Mt:new Y);return l.copy(a).sub(o).normalize(),l}getTangentAt(t,e){let i=this.getUtoTmapping(t);return this.getTangent(i,e)}computeFrenetFrames(t,e=!1){let i=new Y,s=[],r=[],o=[],a=new Y,l=new Ie;for(let f=0;f<=t;f++){let _=f/t;s[f]=this.getTangentAt(_,new Y)}r[0]=new Y,o[0]=new Y;let c=Number.MAX_VALUE,h=Math.abs(s[0].x),d=Math.abs(s[0].y),u=Math.abs(s[0].z);h<=c&&(c=h,i.set(1,0,0)),d<=c&&(c=d,i.set(0,1,0)),u<=c&&i.set(0,0,1),a.crossVectors(s[0],i).normalize(),r[0].crossVectors(s[0],a),o[0].crossVectors(s[0],r[0]);for(let f=1;f<=t;f++){if(r[f]=r[f-1].clone(),o[f]=o[f-1].clone(),a.crossVectors(s[f-1],s[f]),a.length()>Number.EPSILON){a.normalize();let _=Math.acos(xe(s[f-1].dot(s[f]),-1,1));r[f].applyMatrix4(l.makeRotationAxis(a,_))}o[f].crossVectors(s[f],r[f])}if(e===!0){let f=Math.acos(xe(r[0].dot(r[t]),-1,1));f/=t,s[0].dot(a.crossVectors(r[0],r[t]))>0&&(f=-f);for(let _=1;_<=t;_++)r[_].applyMatrix4(l.makeRotationAxis(s[_],f*_)),o[_].crossVectors(s[_],r[_])}return{tangents:s,normals:r,binormals:o}}clone(){return new this.constructor().copy(this)}copy(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}toJSON(){let t={metadata:{version:4.7,type:"Curve",generator:"Curve.toJSON"}};return t.arcLengthDivisions=this.arcLengthDivisions,t.type=this.type,t}fromJSON(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}},lr=class extends Tn{constructor(t=0,e=0,i=1,s=1,r=0,o=Math.PI*2,a=!1,l=0){super(),this.isEllipseCurve=!0,this.type="EllipseCurve",this.aX=t,this.aY=e,this.xRadius=i,this.yRadius=s,this.aStartAngle=r,this.aEndAngle=o,this.aClockwise=a,this.aRotation=l}getPoint(t,e=new Mt){let i=e,s=Math.PI*2,r=this.aEndAngle-this.aStartAngle,o=Math.abs(r)<Number.EPSILON;for(;r<0;)r+=s;for(;r>s;)r-=s;r<Number.EPSILON&&(o?r=0:r=s),this.aClockwise===!0&&!o&&(r===s?r=-s:r=r-s);let a=this.aStartAngle+t*r,l=this.aX+this.xRadius*Math.cos(a),c=this.aY+this.yRadius*Math.sin(a);if(this.aRotation!==0){let h=Math.cos(this.aRotation),d=Math.sin(this.aRotation),u=l-this.aX,f=c-this.aY;l=u*h-f*d+this.aX,c=u*d+f*h+this.aY}return i.set(l,c)}copy(t){return super.copy(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}toJSON(){let t=super.toJSON();return t.aX=this.aX,t.aY=this.aY,t.xRadius=this.xRadius,t.yRadius=this.yRadius,t.aStartAngle=this.aStartAngle,t.aEndAngle=this.aEndAngle,t.aClockwise=this.aClockwise,t.aRotation=this.aRotation,t}fromJSON(t){return super.fromJSON(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}},Wa=class extends lr{constructor(t,e,i,s,r,o){super(t,e,i,i,s,r,o),this.isArcCurve=!0,this.type="ArcCurve"}};function $h(){let n=0,t=0,e=0,i=0;function s(r,o,a,l){n=r,t=a,e=-3*r+3*o-2*a-l,i=2*r-2*o+a+l}return{initCatmullRom:function(r,o,a,l,c){s(o,a,c*(a-r),c*(l-o))},initNonuniformCatmullRom:function(r,o,a,l,c,h,d){let u=(o-r)/c-(a-r)/(c+h)+(a-o)/h,f=(a-o)/h-(l-o)/(h+d)+(l-a)/d;u*=h,f*=h,s(o,a,u,f)},calc:function(r){let o=r*r,a=o*r;return n+t*r+e*o+i*a}}}var df=new Y,pf=new Y,oh=new $h,ah=new $h,lh=new $h,Xa=class extends Tn{constructor(t=[],e=!1,i="centripetal",s=.5){super(),this.isCatmullRomCurve3=!0,this.type="CatmullRomCurve3",this.points=t,this.closed=e,this.curveType=i,this.tension=s}getPoint(t,e=new Y){let i=e,s=this.points,r=s.length,o=(r-(this.closed?0:1))*t,a=Math.floor(o),l=o-a;this.closed?a+=a>0?0:(Math.floor(Math.abs(a)/r)+1)*r:l===0&&a===r-1&&(a=r-2,l=1);let c,h;this.closed||a>0?c=s[(a-1)%r]:(pf.subVectors(s[0],s[1]).add(s[0]),c=pf);let d=s[a%r],u=s[(a+1)%r];if(this.closed||a+2<r?h=s[(a+2)%r]:(df.subVectors(s[r-1],s[r-2]).add(s[r-1]),h=df),this.curveType==="centripetal"||this.curveType==="chordal"){let f=this.curveType==="chordal"?.5:.25,_=Math.pow(c.distanceToSquared(d),f),M=Math.pow(d.distanceToSquared(u),f),m=Math.pow(u.distanceToSquared(h),f);M<1e-4&&(M=1),_<1e-4&&(_=M),m<1e-4&&(m=M),oh.initNonuniformCatmullRom(c.x,d.x,u.x,h.x,_,M,m),ah.initNonuniformCatmullRom(c.y,d.y,u.y,h.y,_,M,m),lh.initNonuniformCatmullRom(c.z,d.z,u.z,h.z,_,M,m)}else this.curveType==="catmullrom"&&(oh.initCatmullRom(c.x,d.x,u.x,h.x,this.tension),ah.initCatmullRom(c.y,d.y,u.y,h.y,this.tension),lh.initCatmullRom(c.z,d.z,u.z,h.z,this.tension));return i.set(oh.calc(l),ah.calc(l),lh.calc(l)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t.closed=this.closed,t.curveType=this.curveType,t.tension=this.tension,t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new Y().fromArray(s))}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}};function mf(n,t,e,i,s){let r=(i-t)*.5,o=(s-e)*.5,a=n*n,l=n*a;return(2*e-2*i+r+o)*l+(-3*e+3*i-2*r-o)*a+r*n+e}function bm(n,t){let e=1-n;return e*e*t}function wm(n,t){return 2*(1-n)*n*t}function Tm(n,t){return n*n*t}function zr(n,t,e,i){return bm(n,t)+wm(n,e)+Tm(n,i)}function Em(n,t){let e=1-n;return e*e*e*t}function Am(n,t){let e=1-n;return 3*e*e*n*t}function Rm(n,t){return 3*(1-n)*n*n*t}function Cm(n,t){return n*n*n*t}function Hr(n,t,e,i,s){return Em(n,t)+Am(n,e)+Rm(n,i)+Cm(n,s)}var io=class extends Tn{constructor(t=new Mt,e=new Mt,i=new Mt,s=new Mt){super(),this.isCubicBezierCurve=!0,this.type="CubicBezierCurve",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new Mt){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Hr(t,s.x,r.x,o.x,a.x),Hr(t,s.y,r.y,o.y,a.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},qa=class extends Tn{constructor(t=new Y,e=new Y,i=new Y,s=new Y){super(),this.isCubicBezierCurve3=!0,this.type="CubicBezierCurve3",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new Y){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Hr(t,s.x,r.x,o.x,a.x),Hr(t,s.y,r.y,o.y,a.y),Hr(t,s.z,r.z,o.z,a.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},so=class extends Tn{constructor(t=new Mt,e=new Mt){super(),this.isLineCurve=!0,this.type="LineCurve",this.v1=t,this.v2=e}getPoint(t,e=new Mt){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new Mt){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},Ya=class extends Tn{constructor(t=new Y,e=new Y){super(),this.isLineCurve3=!0,this.type="LineCurve3",this.v1=t,this.v2=e}getPoint(t,e=new Y){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new Y){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},ro=class extends Tn{constructor(t=new Mt,e=new Mt,i=new Mt){super(),this.isQuadraticBezierCurve=!0,this.type="QuadraticBezierCurve",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new Mt){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(zr(t,s.x,r.x,o.x),zr(t,s.y,r.y,o.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},$a=class extends Tn{constructor(t=new Y,e=new Y,i=new Y){super(),this.isQuadraticBezierCurve3=!0,this.type="QuadraticBezierCurve3",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new Y){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(zr(t,s.x,r.x,o.x),zr(t,s.y,r.y,o.y),zr(t,s.z,r.z,o.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},oo=class extends Tn{constructor(t=[]){super(),this.isSplineCurve=!0,this.type="SplineCurve",this.points=t}getPoint(t,e=new Mt){let i=e,s=this.points,r=(s.length-1)*t,o=Math.floor(r),a=r-o,l=s[o===0?o:o-1],c=s[o],h=s[o>s.length-2?s.length-1:o+1],d=s[o>s.length-3?s.length-1:o+2];return i.set(mf(a,l.x,c.x,h.x,d.x),mf(a,l.y,c.y,h.y,d.y)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new Mt().fromArray(s))}return this}},ph=Object.freeze({__proto__:null,ArcCurve:Wa,CatmullRomCurve3:Xa,CubicBezierCurve:io,CubicBezierCurve3:qa,EllipseCurve:lr,LineCurve:so,LineCurve3:Ya,QuadraticBezierCurve:ro,QuadraticBezierCurve3:$a,SplineCurve:oo}),Za=class extends Tn{constructor(){super(),this.type="CurvePath",this.curves=[],this.autoClose=!1,this.cacheLengths=null}add(t){this.curves.push(t)}closePath(){let t=this.curves[0].getPoint(0),e=this.curves[this.curves.length-1].getPoint(1);if(!t.equals(e)){let i=t.isVector2===!0?"LineCurve":"LineCurve3";this.curves.push(new ph[i](e,t))}return this}getPoint(t,e){let i=t*this.getLength(),s=this.getCurveLengths(),r=0;for(;r<s.length;){if(s[r]>=i){let o=s[r]-i,a=this.curves[r],l=a.getLength(),c=l===0?0:1-o/l;return a.getPointAt(c,e)}r++}return null}getLength(){let t=this.getCurveLengths();return t[t.length-1]}updateArcLengths(){this.needsUpdate=!0,this.cacheLengths=null,this.getCurveLengths()}getCurveLengths(){if(this.cacheLengths&&this.cacheLengths.length===this.curves.length)return this.cacheLengths;let t=[],e=0;for(let i=0,s=this.curves.length;i<s;i++)e+=this.curves[i].getLength(),t.push(e);return this.cacheLengths=t,t}getSpacedPoints(t=40){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return this.autoClose&&e.push(e[0]),e}getPoints(t=12){let e=[],i;for(let s=0,r=this.curves;s<r.length;s++){let o=r[s],a=o.isEllipseCurve?t*2:o.isLineCurve||o.isLineCurve3?1:o.isSplineCurve?t*o.points.length:t,l=o.getPoints(a);for(let c=0;c<l.length;c++){let h=l[c];i&&i.equals(h)||(e.push(h),i=h)}}return this.autoClose&&e.length>1&&!e[e.length-1].equals(e[0])&&e.push(e[0]),e}copy(t){super.copy(t),this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(s.clone())}return this.autoClose=t.autoClose,this.cacheLengths=null,this}toJSON(){let t=super.toJSON();t.autoClose=this.autoClose,t.curves=[];for(let e=0,i=this.curves.length;e<i;e++){let s=this.curves[e];t.curves.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.autoClose=t.autoClose,this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(new ph[s.type]().fromJSON(s))}return this.cacheLengths=null,this}},qi=class extends Za{constructor(t){super(),this.type="Path",this.currentPoint=new Mt,t&&this.setFromPoints(t)}setFromPoints(t){this.moveTo(t[0].x,t[0].y);for(let e=1,i=t.length;e<i;e++)this.lineTo(t[e].x,t[e].y);return this}moveTo(t,e){return this.currentPoint.set(t,e),this}lineTo(t,e){let i=new so(this.currentPoint.clone(),new Mt(t,e));return this.curves.push(i),this.currentPoint.set(t,e),this}quadraticCurveTo(t,e,i,s){let r=new ro(this.currentPoint.clone(),new Mt(t,e),new Mt(i,s));return this.curves.push(r),this.currentPoint.set(i,s),this}bezierCurveTo(t,e,i,s,r,o){let a=new io(this.currentPoint.clone(),new Mt(t,e),new Mt(i,s),new Mt(r,o));return this.curves.push(a),this.currentPoint.set(r,o),this}splineThru(t){let e=[this.currentPoint.clone()].concat(t),i=new oo(e);return this.curves.push(i),this.currentPoint.copy(t[t.length-1]),this}arc(t,e,i,s,r,o){let a=this.currentPoint.x,l=this.currentPoint.y;return this.absarc(t+a,e+l,i,s,r,o),this}absarc(t,e,i,s,r,o){return this.absellipse(t,e,i,i,s,r,o),this}ellipse(t,e,i,s,r,o,a,l){let c=this.currentPoint.x,h=this.currentPoint.y;return this.absellipse(t+c,e+h,i,s,r,o,a,l),this}absellipse(t,e,i,s,r,o,a,l){let c=new lr(t,e,i,s,r,o,a,l);if(this.curves.length>0){let d=c.getPoint(0);d.equals(this.currentPoint)||this.lineTo(d.x,d.y)}this.curves.push(c);let h=c.getPoint(1);return this.currentPoint.copy(h),this}copy(t){return super.copy(t),this.currentPoint.copy(t.currentPoint),this}toJSON(){let t=super.toJSON();return t.currentPoint=this.currentPoint.toArray(),t}fromJSON(t){return super.fromJSON(t),this.currentPoint.fromArray(t.currentPoint),this}},Yi=class extends qi{constructor(t){super(t),this.uuid=mr(),this.type="Shape",this.holes=[]}getPointsHoles(t){let e=[];for(let i=0,s=this.holes.length;i<s;i++)e[i]=this.holes[i].getPoints(t);return e}extractPoints(t){return{shape:this.getPoints(t),holes:this.getPointsHoles(t)}}copy(t){super.copy(t),this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.uuid=this.uuid,t.holes=[];for(let e=0,i=this.holes.length;e<i;e++){let s=this.holes[e];t.holes.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.uuid=t.uuid,this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(new qi().fromJSON(s))}return this}};function Pm(n,t,e=2){let i=t&&t.length,s=i?t[0]*e:n.length,r=dd(n,0,s,e,!0),o=[];if(!r||r.next===r.prev)return o;let a,l,c;if(i&&(r=Um(n,t,r,e)),n.length>80*e){a=n[0],l=n[1];let h=a,d=l;for(let u=e;u<s;u+=e){let f=n[u],_=n[u+1];f<a&&(a=f),_<l&&(l=_),f>h&&(h=f),_>d&&(d=_)}c=Math.max(h-a,d-l),c=c!==0?32767/c:0}return ao(r,o,e,a,l,c,0),o}function dd(n,t,e,i,s){let r;if(s===qm(n,t,e,i)>0)for(let o=t;o<e;o+=i)r=gf(o/i|0,n[o],n[o+1],r);else for(let o=e-i;o>=t;o-=i)r=gf(o/i|0,n[o],n[o+1],r);return r&&cr(r,r.next)&&(co(r),r=r.next),r}function vs(n,t){if(!n)return n;t||(t=n);let e=n,i;do if(i=!1,!e.steiner&&(cr(e,e.next)||Be(e.prev,e,e.next)===0)){if(co(e),e=t=e.prev,e===e.next)break;i=!0}else e=e.next;while(i||e!==t);return t}function ao(n,t,e,i,s,r,o){if(!n)return;!o&&r&&zm(n,i,s,r);let a=n;for(;n.prev!==n.next;){let l=n.prev,c=n.next;if(r?Lm(n,i,s,r):Im(n)){t.push(l.i,n.i,c.i),co(n),n=c.next,a=c.next;continue}if(n=c,n===a){o?o===1?(n=Dm(vs(n),t),ao(n,t,e,i,s,r,2)):o===2&&Nm(n,t,e,i,s,r):ao(vs(n),t,e,i,s,r,1);break}}}function Im(n){let t=n.prev,e=n,i=n.next;if(Be(t,e,i)>=0)return!1;let s=t.x,r=e.x,o=i.x,a=t.y,l=e.y,c=i.y,h=Math.min(s,r,o),d=Math.min(a,l,c),u=Math.max(s,r,o),f=Math.max(a,l,c),_=i.next;for(;_!==t;){if(_.x>=h&&_.x<=u&&_.y>=d&&_.y<=f&&kr(s,a,r,l,o,c,_.x,_.y)&&Be(_.prev,_,_.next)>=0)return!1;_=_.next}return!0}function Lm(n,t,e,i){let s=n.prev,r=n,o=n.next;if(Be(s,r,o)>=0)return!1;let a=s.x,l=r.x,c=o.x,h=s.y,d=r.y,u=o.y,f=Math.min(a,l,c),_=Math.min(h,d,u),M=Math.max(a,l,c),m=Math.max(h,d,u),g=mh(f,_,t,e,i),x=mh(M,m,t,e,i),w=n.prevZ,v=n.nextZ;for(;w&&w.z>=g&&v&&v.z<=x;){if(w.x>=f&&w.x<=M&&w.y>=_&&w.y<=m&&w!==s&&w!==o&&kr(a,h,l,d,c,u,w.x,w.y)&&Be(w.prev,w,w.next)>=0||(w=w.prevZ,v.x>=f&&v.x<=M&&v.y>=_&&v.y<=m&&v!==s&&v!==o&&kr(a,h,l,d,c,u,v.x,v.y)&&Be(v.prev,v,v.next)>=0))return!1;v=v.nextZ}for(;w&&w.z>=g;){if(w.x>=f&&w.x<=M&&w.y>=_&&w.y<=m&&w!==s&&w!==o&&kr(a,h,l,d,c,u,w.x,w.y)&&Be(w.prev,w,w.next)>=0)return!1;w=w.prevZ}for(;v&&v.z<=x;){if(v.x>=f&&v.x<=M&&v.y>=_&&v.y<=m&&v!==s&&v!==o&&kr(a,h,l,d,c,u,v.x,v.y)&&Be(v.prev,v,v.next)>=0)return!1;v=v.nextZ}return!0}function Dm(n,t){let e=n;do{let i=e.prev,s=e.next.next;!cr(i,s)&&md(i,e,e.next,s)&&lo(i,s)&&lo(s,i)&&(t.push(i.i,e.i,s.i),co(e),co(e.next),e=n=s),e=e.next}while(e!==n);return vs(e)}function Nm(n,t,e,i,s,r){let o=n;do{let a=o.next.next;for(;a!==o.prev;){if(o.i!==a.i&&Vm(o,a)){let l=gd(o,a);o=vs(o,o.next),l=vs(l,l.next),ao(o,t,e,i,s,r,0),ao(l,t,e,i,s,r,0);return}a=a.next}o=o.next}while(o!==n)}function Um(n,t,e,i){let s=[];for(let r=0,o=t.length;r<o;r++){let a=t[r]*i,l=r<o-1?t[r+1]*i:n.length,c=dd(n,a,l,i,!1);c===c.next&&(c.steiner=!0),s.push(Gm(c))}s.sort(Fm);for(let r=0;r<s.length;r++)e=Om(s[r],e);return e}function Fm(n,t){let e=n.x-t.x;if(e===0&&(e=n.y-t.y,e===0)){let i=(n.next.y-n.y)/(n.next.x-n.x),s=(t.next.y-t.y)/(t.next.x-t.x);e=i-s}return e}function Om(n,t){let e=Bm(n,t);if(!e)return t;let i=gd(e,n);return vs(i,i.next),vs(e,e.next)}function Bm(n,t){let e=t,i=n.x,s=n.y,r=-1/0,o;if(cr(n,e))return e;do{if(cr(n,e.next))return e.next;if(s<=e.y&&s>=e.next.y&&e.next.y!==e.y){let d=e.x+(s-e.y)*(e.next.x-e.x)/(e.next.y-e.y);if(d<=i&&d>r&&(r=d,o=e.x<e.next.x?e:e.next,d===i))return o}e=e.next}while(e!==t);if(!o)return null;let a=o,l=o.x,c=o.y,h=1/0;e=o;do{if(i>=e.x&&e.x>=l&&i!==e.x&&pd(s<c?i:r,s,l,c,s<c?r:i,s,e.x,e.y)){let d=Math.abs(s-e.y)/(i-e.x);lo(e,n)&&(d<h||d===h&&(e.x>o.x||e.x===o.x&&km(o,e)))&&(o=e,h=d)}e=e.next}while(e!==a);return o}function km(n,t){return Be(n.prev,n,t.prev)<0&&Be(t.next,n,n.next)<0}function zm(n,t,e,i){let s=n;do s.z===0&&(s.z=mh(s.x,s.y,t,e,i)),s.prevZ=s.prev,s.nextZ=s.next,s=s.next;while(s!==n);s.prevZ.nextZ=null,s.prevZ=null,Hm(s)}function Hm(n){let t,e=1;do{let i=n,s;n=null;let r=null;for(t=0;i;){t++;let o=i,a=0;for(let c=0;c<e&&(a++,o=o.nextZ,!!o);c++);let l=e;for(;a>0||l>0&&o;)a!==0&&(l===0||!o||i.z<=o.z)?(s=i,i=i.nextZ,a--):(s=o,o=o.nextZ,l--),r?r.nextZ=s:n=s,s.prevZ=r,r=s;i=o}r.nextZ=null,e*=2}while(t>1);return n}function mh(n,t,e,i,s){return n=(n-e)*s|0,t=(t-i)*s|0,n=(n|n<<8)&16711935,n=(n|n<<4)&252645135,n=(n|n<<2)&858993459,n=(n|n<<1)&1431655765,t=(t|t<<8)&16711935,t=(t|t<<4)&252645135,t=(t|t<<2)&858993459,t=(t|t<<1)&1431655765,n|t<<1}function Gm(n){let t=n,e=n;do(t.x<e.x||t.x===e.x&&t.y<e.y)&&(e=t),t=t.next;while(t!==n);return e}function pd(n,t,e,i,s,r,o,a){return(s-o)*(t-a)>=(n-o)*(r-a)&&(n-o)*(i-a)>=(e-o)*(t-a)&&(e-o)*(r-a)>=(s-o)*(i-a)}function kr(n,t,e,i,s,r,o,a){return!(n===o&&t===a)&&pd(n,t,e,i,s,r,o,a)}function Vm(n,t){return n.next.i!==t.i&&n.prev.i!==t.i&&!Wm(n,t)&&(lo(n,t)&&lo(t,n)&&Xm(n,t)&&(Be(n.prev,n,t.prev)||Be(n,t.prev,t))||cr(n,t)&&Be(n.prev,n,n.next)>0&&Be(t.prev,t,t.next)>0)}function Be(n,t,e){return(t.y-n.y)*(e.x-t.x)-(t.x-n.x)*(e.y-t.y)}function cr(n,t){return n.x===t.x&&n.y===t.y}function md(n,t,e,i){let s=wa(Be(n,t,e)),r=wa(Be(n,t,i)),o=wa(Be(e,i,n)),a=wa(Be(e,i,t));return!!(s!==r&&o!==a||s===0&&ba(n,e,t)||r===0&&ba(n,i,t)||o===0&&ba(e,n,i)||a===0&&ba(e,t,i))}function ba(n,t,e){return t.x<=Math.max(n.x,e.x)&&t.x>=Math.min(n.x,e.x)&&t.y<=Math.max(n.y,e.y)&&t.y>=Math.min(n.y,e.y)}function wa(n){return n>0?1:n<0?-1:0}function Wm(n,t){let e=n;do{if(e.i!==n.i&&e.next.i!==n.i&&e.i!==t.i&&e.next.i!==t.i&&md(e,e.next,n,t))return!0;e=e.next}while(e!==n);return!1}function lo(n,t){return Be(n.prev,n,n.next)<0?Be(n,t,n.next)>=0&&Be(n,n.prev,t)>=0:Be(n,t,n.prev)<0||Be(n,n.next,t)<0}function Xm(n,t){let e=n,i=!1,s=(n.x+t.x)/2,r=(n.y+t.y)/2;do e.y>r!=e.next.y>r&&e.next.y!==e.y&&s<(e.next.x-e.x)*(r-e.y)/(e.next.y-e.y)+e.x&&(i=!i),e=e.next;while(e!==n);return i}function gd(n,t){let e=gh(n.i,n.x,n.y),i=gh(t.i,t.x,t.y),s=n.next,r=t.prev;return n.next=t,t.prev=n,e.next=s,s.prev=e,i.next=e,e.prev=i,r.next=i,i.prev=r,i}function gf(n,t,e,i){let s=gh(n,t,e);return i?(s.next=i.next,s.prev=i,i.next.prev=s,i.next=s):(s.prev=s,s.next=s),s}function co(n){n.next.prev=n.prev,n.prev.next=n.next,n.prevZ&&(n.prevZ.nextZ=n.nextZ),n.nextZ&&(n.nextZ.prevZ=n.prevZ)}function gh(n,t,e){return{i:n,x:t,y:e,prev:null,next:null,z:0,prevZ:null,nextZ:null,steiner:!1}}function qm(n,t,e,i){let s=0;for(let r=t,o=e-i;r<e;r+=i)s+=(n[o]-n[r])*(n[r+1]+n[o+1]),o=r;return s}var _h=class{static triangulate(t,e,i=2){return Pm(t,e,i)}},ti=class n{static area(t){let e=t.length,i=0;for(let s=e-1,r=0;r<e;s=r++)i+=t[s].x*t[r].y-t[r].x*t[s].y;return i*.5}static isClockWise(t){return n.area(t)<0}static triangulateShape(t,e){let i=[],s=[],r=[];_f(t),xf(i,t);let o=t.length;e.forEach(_f);for(let l=0;l<e.length;l++)s.push(o),o+=e[l].length,xf(i,e[l]);let a=_h.triangulate(i,s);for(let l=0;l<a.length;l+=3)r.push(a.slice(l,l+3));return r}};function _f(n){let t=n.length;t>2&&n[t-1].equals(n[0])&&n.pop()}function xf(n,t){for(let e=0;e<t.length;e++)n.push(t[e].x),n.push(t[e].y)}var ho=class n extends en{constructor(t=new Yi([new Mt(.5,.5),new Mt(-.5,.5),new Mt(-.5,-.5),new Mt(.5,-.5)]),e={}){super(),this.type="ExtrudeGeometry",this.parameters={shapes:t,options:e},t=Array.isArray(t)?t:[t];let i=this,s=[],r=[];for(let a=0,l=t.length;a<l;a++){let c=t[a];o(c)}this.setAttribute("position",new Me(s,3)),this.setAttribute("uv",new Me(r,2)),this.computeVertexNormals();function o(a){let l=[],c=e.curveSegments!==void 0?e.curveSegments:12,h=e.steps!==void 0?e.steps:1,d=e.depth!==void 0?e.depth:1,u=e.bevelEnabled!==void 0?e.bevelEnabled:!0,f=e.bevelThickness!==void 0?e.bevelThickness:.2,_=e.bevelSize!==void 0?e.bevelSize:f-.1,M=e.bevelOffset!==void 0?e.bevelOffset:0,m=e.bevelSegments!==void 0?e.bevelSegments:3,g=e.extrudePath,x=e.UVGenerator!==void 0?e.UVGenerator:Ym,w,v=!1,R,T,p,y;if(g){w=g.getSpacedPoints(h),v=!0,u=!1;let ut=g.isCatmullRomCurve3?g.closed:!1;R=g.computeFrenetFrames(h,ut),T=new Y,p=new Y,y=new Y}u||(m=0,f=0,_=0,M=0);let E=a.extractPoints(c),A=E.shape,C=E.holes;if(!ti.isClockWise(A)){A=A.reverse();for(let ut=0,_t=C.length;ut<_t;ut++){let mt=C[ut];ti.isClockWise(mt)&&(C[ut]=mt.reverse())}}function H(ut){let mt=10000000000000001e-36,Nt=ut[0];for(let wt=1;wt<=ut.length;wt++){let ne=wt%ut.length,Bt=ut[ne],le=Bt.x-Nt.x,Ot=Bt.y-Nt.y,Kt=le*le+Ot*Ot,k=Math.max(Math.abs(Bt.x),Math.abs(Bt.y),Math.abs(Nt.x),Math.abs(Nt.y)),Le=mt*k*k;if(Kt<=Le){ut.splice(ne,1),wt--;continue}Nt=Bt}}H(A),C.forEach(H);let U=C.length,N=A;for(let ut=0;ut<U;ut++){let _t=C[ut];A=A.concat(_t)}function F(ut,_t,mt){return _t||se("ExtrudeGeometry: vec does not exist"),ut.clone().addScaledVector(_t,mt)}let L=A.length;function q(ut,_t,mt){let Nt,wt,ne,Bt=ut.x-_t.x,le=ut.y-_t.y,Ot=mt.x-ut.x,Kt=mt.y-ut.y,k=Bt*Bt+le*le,Le=Bt*Kt-le*Ot;if(Math.abs(Le)>Number.EPSILON){let me=Math.sqrt(k),be=Math.sqrt(Ot*Ot+Kt*Kt),It=_t.x-le/me,ge=_t.y+Bt/me,qt=mt.x-Kt/be,kt=mt.y+Ot/be,P=((qt-It)*Kt-(kt-ge)*Ot)/(Bt*Kt-le*Ot);Nt=It+Bt*P-ut.x,wt=ge+le*P-ut.y;let S=Nt*Nt+wt*wt;if(S<=2)return new Mt(Nt,wt);ne=Math.sqrt(S/2)}else{let me=!1;Bt>Number.EPSILON?Ot>Number.EPSILON&&(me=!0):Bt<-Number.EPSILON?Ot<-Number.EPSILON&&(me=!0):Math.sign(le)===Math.sign(Kt)&&(me=!0),me?(Nt=-le,wt=Bt,ne=Math.sqrt(k)):(Nt=Bt,wt=le,ne=Math.sqrt(k/2))}return new Mt(Nt/ne,wt/ne)}let X=[];for(let ut=0,_t=N.length,mt=_t-1,Nt=ut+1;ut<_t;ut++,mt++,Nt++)mt===_t&&(mt=0),Nt===_t&&(Nt=0),X[ut]=q(N[ut],N[mt],N[Nt]);let tt=[],ht,St=X.concat();for(let ut=0,_t=U;ut<_t;ut++){let mt=C[ut];ht=[];for(let Nt=0,wt=mt.length,ne=wt-1,Bt=Nt+1;Nt<wt;Nt++,ne++,Bt++)ne===wt&&(ne=0),Bt===wt&&(Bt=0),ht[Nt]=q(mt[Nt],mt[ne],mt[Bt]);tt.push(ht),St=St.concat(ht)}let Ft;if(m===0)Ft=ti.triangulateShape(N,C);else{let ut=[],_t=[];for(let mt=0;mt<m;mt++){let Nt=mt/m,wt=f*Math.cos(Nt*Math.PI/2),ne=_*Math.sin(Nt*Math.PI/2)+M;for(let Bt=0,le=N.length;Bt<le;Bt++){let Ot=F(N[Bt],X[Bt],ne);Yt(Ot.x,Ot.y,-wt),Nt===0&&ut.push(Ot)}for(let Bt=0,le=U;Bt<le;Bt++){let Ot=C[Bt];ht=tt[Bt];let Kt=[];for(let k=0,Le=Ot.length;k<Le;k++){let me=F(Ot[k],ht[k],ne);Yt(me.x,me.y,-wt),Nt===0&&Kt.push(me)}Nt===0&&_t.push(Kt)}}Ft=ti.triangulateShape(ut,_t)}let J=Ft.length,Pt=_+M;for(let ut=0;ut<L;ut++){let _t=u?F(A[ut],St[ut],Pt):A[ut];v?(p.copy(R.normals[0]).multiplyScalar(_t.x),T.copy(R.binormals[0]).multiplyScalar(_t.y),y.copy(w[0]).add(p).add(T),Yt(y.x,y.y,y.z)):Yt(_t.x,_t.y,0)}for(let ut=1;ut<=h;ut++)for(let _t=0;_t<L;_t++){let mt=u?F(A[_t],St[_t],Pt):A[_t];v?(p.copy(R.normals[ut]).multiplyScalar(mt.x),T.copy(R.binormals[ut]).multiplyScalar(mt.y),y.copy(w[ut]).add(p).add(T),Yt(y.x,y.y,y.z)):Yt(mt.x,mt.y,d/h*ut)}for(let ut=m-1;ut>=0;ut--){let _t=ut/m,mt=f*Math.cos(_t*Math.PI/2),Nt=_*Math.sin(_t*Math.PI/2)+M;for(let wt=0,ne=N.length;wt<ne;wt++){let Bt=F(N[wt],X[wt],Nt);Yt(Bt.x,Bt.y,d+mt)}for(let wt=0,ne=C.length;wt<ne;wt++){let Bt=C[wt];ht=tt[wt];for(let le=0,Ot=Bt.length;le<Ot;le++){let Kt=F(Bt[le],ht[le],Nt);v?Yt(Kt.x,Kt.y+w[h-1].y,w[h-1].x+mt):Yt(Kt.x,Kt.y,d+mt)}}}Dt(),Ht();function Dt(){let ut=s.length/3;if(u){let _t=0,mt=L*_t;for(let Nt=0;Nt<J;Nt++){let wt=Ft[Nt];ye(wt[2]+mt,wt[1]+mt,wt[0]+mt)}_t=h+m*2,mt=L*_t;for(let Nt=0;Nt<J;Nt++){let wt=Ft[Nt];ye(wt[0]+mt,wt[1]+mt,wt[2]+mt)}}else{for(let _t=0;_t<J;_t++){let mt=Ft[_t];ye(mt[2],mt[1],mt[0])}for(let _t=0;_t<J;_t++){let mt=Ft[_t];ye(mt[0]+L*h,mt[1]+L*h,mt[2]+L*h)}}i.addGroup(ut,s.length/3-ut,0)}function Ht(){let ut=s.length/3,_t=0;Rt(N,_t),_t+=N.length;for(let mt=0,Nt=C.length;mt<Nt;mt++){let wt=C[mt];Rt(wt,_t),_t+=wt.length}i.addGroup(ut,s.length/3-ut,1)}function Rt(ut,_t){let mt=ut.length;for(;--mt>=0;){let Nt=mt,wt=mt-1;wt<0&&(wt=ut.length-1);for(let ne=0,Bt=h+m*2;ne<Bt;ne++){let le=L*ne,Ot=L*(ne+1),Kt=_t+Nt+le,k=_t+wt+le,Le=_t+wt+Ot,me=_t+Nt+Ot;Jt(Kt,k,Le,me)}}}function Yt(ut,_t,mt){l.push(ut),l.push(_t),l.push(mt)}function ye(ut,_t,mt){oe(ut),oe(_t),oe(mt);let Nt=s.length/3,wt=x.generateTopUV(i,s,Nt-3,Nt-2,Nt-1);pe(wt[0]),pe(wt[1]),pe(wt[2])}function Jt(ut,_t,mt,Nt){oe(ut),oe(_t),oe(Nt),oe(_t),oe(mt),oe(Nt);let wt=s.length/3,ne=x.generateSideWallUV(i,s,wt-6,wt-3,wt-2,wt-1);pe(ne[0]),pe(ne[1]),pe(ne[3]),pe(ne[1]),pe(ne[2]),pe(ne[3])}function oe(ut){s.push(l[ut*3+0]),s.push(l[ut*3+1]),s.push(l[ut*3+2])}function pe(ut){r.push(ut.x),r.push(ut.y)}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes,i=this.parameters.options;return $m(e,i,t)}static fromJSON(t,e){let i=[];for(let r=0,o=t.shapes.length;r<o;r++){let a=e[t.shapes[r]];i.push(a)}let s=t.options.extrudePath;return s!==void 0&&(t.options.extrudePath=new ph[s.type]().fromJSON(s)),new n(i,t.options)}},Ym={generateTopUV:function(n,t,e,i,s){let r=t[e*3],o=t[e*3+1],a=t[i*3],l=t[i*3+1],c=t[s*3],h=t[s*3+1];return[new Mt(r,o),new Mt(a,l),new Mt(c,h)]},generateSideWallUV:function(n,t,e,i,s,r){let o=t[e*3],a=t[e*3+1],l=t[e*3+2],c=t[i*3],h=t[i*3+1],d=t[i*3+2],u=t[s*3],f=t[s*3+1],_=t[s*3+2],M=t[r*3],m=t[r*3+1],g=t[r*3+2];return Math.abs(a-h)<Math.abs(o-c)?[new Mt(o,1-l),new Mt(c,1-d),new Mt(u,1-_),new Mt(M,1-g)]:[new Mt(a,1-l),new Mt(h,1-d),new Mt(f,1-_),new Mt(m,1-g)]}};function $m(n,t,e){if(e.shapes=[],Array.isArray(n))for(let i=0,s=n.length;i<s;i++){let r=n[i];e.shapes.push(r.uuid)}else e.shapes.push(n.uuid);return e.options=Object.assign({},t),t.extrudePath!==void 0&&(e.options.extrudePath=t.extrudePath.toJSON()),e}var uo=class n extends en{constructor(t=[new Mt(0,-.5),new Mt(.5,0),new Mt(0,.5)],e=12,i=0,s=Math.PI*2){super(),this.type="LatheGeometry",this.parameters={points:t,segments:e,phiStart:i,phiLength:s},e=Math.floor(e),s=xe(s,0,Math.PI*2);let r=[],o=[],a=[],l=[],c=[],h=1/e,d=new Y,u=new Mt,f=new Y,_=new Y,M=new Y,m=0,g=0;for(let x=0;x<=t.length-1;x++)switch(x){case 0:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,f.x=g*1,f.y=-m,f.z=g*0,M.copy(f),f.normalize(),l.push(f.x,f.y,f.z);break;case t.length-1:M.normalize(),l.push(M.x,M.y,M.z);break;default:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,f.x=g*1,f.y=-m,f.z=g*0,_.copy(f),f.x+=M.x,f.y+=M.y,f.z+=M.z,f.normalize(),l.push(f.x,f.y,f.z),M.copy(_)}for(let x=0;x<=e;x++){let w=i+x*h*s,v=Math.sin(w),R=Math.cos(w);for(let T=0;T<=t.length-1;T++){d.x=t[T].x*v,d.y=t[T].y,d.z=t[T].x*R,o.push(d.x,d.y,d.z),u.x=x/e,u.y=T/(t.length-1),a.push(u.x,u.y);let p=l[3*T+0]*v,y=l[3*T+1],E=l[3*T+0]*R;c.push(p,y,E)}}for(let x=0;x<e;x++)for(let w=0;w<t.length-1;w++){let v=w+x*t.length,R=v,T=v+t.length,p=v+t.length+1,y=v+1;r.push(R,T,y),r.push(p,y,T)}this.setIndex(r),this.setAttribute("position",new Me(o,3)),this.setAttribute("uv",new Me(a,2)),this.setAttribute("normal",new Me(c,3))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.points,t.segments,t.phiStart,t.phiLength)}};var bi=class n extends en{constructor(t=1,e=1,i=1,s=1){super(),this.type="PlaneGeometry",this.parameters={width:t,height:e,widthSegments:i,heightSegments:s};let r=t/2,o=e/2,a=Math.floor(i),l=Math.floor(s),c=a+1,h=l+1,d=t/a,u=e/l,f=[],_=[],M=[],m=[];for(let g=0;g<h;g++){let x=g*u-o;for(let w=0;w<c;w++){let v=w*d-r;_.push(v,-x,0),M.push(0,0,1),m.push(w/a),m.push(1-g/l)}}for(let g=0;g<l;g++)for(let x=0;x<a;x++){let w=x+c*g,v=x+c*(g+1),R=x+1+c*(g+1),T=x+1+c*g;f.push(w,v,T),f.push(v,R,T)}this.setIndex(f),this.setAttribute("position",new Me(_,3)),this.setAttribute("normal",new Me(M,3)),this.setAttribute("uv",new Me(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.widthSegments,t.heightSegments)}},wi=class n extends en{constructor(t=.5,e=1,i=32,s=1,r=0,o=Math.PI*2){super(),this.type="RingGeometry",this.parameters={innerRadius:t,outerRadius:e,thetaSegments:i,phiSegments:s,thetaStart:r,thetaLength:o},i=Math.max(3,i),s=Math.max(1,s);let a=[],l=[],c=[],h=[],d=t,u=(e-t)/s,f=new Y,_=new Mt;for(let M=0;M<=s;M++){for(let m=0;m<=i;m++){let g=r+m/i*o;f.x=d*Math.cos(g),f.y=d*Math.sin(g),l.push(f.x,f.y,f.z),c.push(0,0,1),_.x=(f.x/e+1)/2,_.y=(f.y/e+1)/2,h.push(_.x,_.y)}d+=u}for(let M=0;M<s;M++){let m=M*(i+1);for(let g=0;g<i;g++){let x=g+m,w=x,v=x+i+1,R=x+i+2,T=x+1;a.push(w,v,T),a.push(v,R,T)}}this.setIndex(a),this.setAttribute("position",new Me(l,3)),this.setAttribute("normal",new Me(c,3)),this.setAttribute("uv",new Me(h,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.innerRadius,t.outerRadius,t.thetaSegments,t.phiSegments,t.thetaStart,t.thetaLength)}},fo=class n extends en{constructor(t=new Yi([new Mt(0,.5),new Mt(-.5,-.5),new Mt(.5,-.5)]),e=12){super(),this.type="ShapeGeometry",this.parameters={shapes:t,curveSegments:e};let i=[],s=[],r=[],o=[],a=0,l=0;if(Array.isArray(t)===!1)c(t);else for(let h=0;h<t.length;h++)c(t[h]),this.addGroup(a,l,h),a+=l,l=0;this.setIndex(i),this.setAttribute("position",new Me(s,3)),this.setAttribute("normal",new Me(r,3)),this.setAttribute("uv",new Me(o,2));function c(h){let d=s.length/3,u=h.extractPoints(e),f=u.shape,_=u.holes;ti.isClockWise(f)===!1&&(f=f.reverse());for(let m=0,g=_.length;m<g;m++){let x=_[m];ti.isClockWise(x)===!0&&(_[m]=x.reverse())}let M=ti.triangulateShape(f,_);for(let m=0,g=_.length;m<g;m++){let x=_[m];f=f.concat(x)}for(let m=0,g=f.length;m<g;m++){let x=f[m];s.push(x.x,x.y,0),r.push(0,0,1),o.push(x.x,x.y)}for(let m=0,g=M.length;m<g;m++){let x=M[m],w=x[0]+d,v=x[1]+d,R=x[2]+d;i.push(w,v,R),l+=3}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes;return Zm(e,t)}static fromJSON(t,e){let i=[];for(let s=0,r=t.shapes.length;s<r;s++){let o=e[t.shapes[s]];i.push(o)}return new n(i,t.curveSegments)}};function Zm(n,t){if(t.shapes=[],Array.isArray(n))for(let e=0,i=n.length;e<i;e++){let s=n[e];t.shapes.push(s.uuid)}else t.shapes.push(n.uuid);return t}var po=class n extends en{constructor(t=1,e=32,i=16,s=0,r=Math.PI*2,o=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:t,widthSegments:e,heightSegments:i,phiStart:s,phiLength:r,thetaStart:o,thetaLength:a},e=Math.max(3,Math.floor(e)),i=Math.max(2,Math.floor(i));let l=Math.min(o+a,Math.PI),c=0,h=[],d=new Y,u=new Y,f=[],_=[],M=[],m=[];for(let g=0;g<=i;g++){let x=[],w=g/i,v=o+w*a,R=t*Math.cos(v),T=Math.sqrt(t*t-R*R),p=0;g===0&&o===0?p=.5/e:g===i&&l===Math.PI&&(p=-.5/e);for(let y=0;y<=e;y++){let E=y/e,A=s+E*r;d.x=-T*Math.cos(A),d.y=R,d.z=T*Math.sin(A),_.push(d.x,d.y,d.z),u.copy(d).normalize(),M.push(u.x,u.y,u.z),m.push(E+p,1-w),x.push(c++)}h.push(x)}for(let g=0;g<i;g++)for(let x=0;x<e;x++){let w=h[g][x+1],v=h[g][x],R=h[g+1][x],T=h[g+1][x+1];(g!==0||o>0)&&f.push(w,v,T),(g!==i-1||l<Math.PI)&&f.push(v,R,T)}this.setIndex(f),this.setAttribute("position",new Me(_,3)),this.setAttribute("normal",new Me(M,3)),this.setAttribute("uv",new Me(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.widthSegments,t.heightSegments,t.phiStart,t.phiLength,t.thetaStart,t.thetaLength)}};function As(n){let t={};for(let e in n){t[e]={};for(let i in n[e]){let s=n[e][i];if(yf(s))s.isRenderTargetTexture?(ee("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),t[e][i]=null):t[e][i]=s.clone();else if(Array.isArray(s))if(yf(s[0])){let r=[];for(let o=0,a=s.length;o<a;o++)r[o]=s[o].clone();t[e][i]=r}else t[e][i]=s.slice();else t[e][i]=s}}return t}function hn(n){let t={};for(let e=0;e<n.length;e++){let i=As(n[e]);for(let s in i)t[s]=i[s]}return t}function yf(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function Jm(n){let t=[];for(let e=0;e<n.length;e++)t.push(n[e].clone());return t}function Zh(n){let t=n.getRenderTarget();return t===null?n.outputColorSpace:t.isXRRenderTarget===!0?t.texture.colorSpace:ve.workingColorSpace}var _d={clone:As,merge:hn},Km=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,Qm=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,Fn=class extends vi{constructor(t){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=Km,this.fragmentShader=Qm,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,t!==void 0&&this.setValues(t)}copy(t){return super.copy(t),this.fragmentShader=t.fragmentShader,this.vertexShader=t.vertexShader,this.uniforms=As(t.uniforms),this.uniformsGroups=Jm(t.uniformsGroups),this.defines=Object.assign({},t.defines),this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.fog=t.fog,this.lights=t.lights,this.clipping=t.clipping,this.extensions=Object.assign({},t.extensions),this.glslVersion=t.glslVersion,this.defaultAttributeValues=Object.assign({},t.defaultAttributeValues),this.index0AttributeName=t.index0AttributeName,this.uniformsNeedUpdate=t.uniformsNeedUpdate,this}toJSON(t){let e=super.toJSON(t);e.glslVersion=this.glslVersion,e.uniforms={};for(let s in this.uniforms){let o=this.uniforms[s].value;o&&o.isTexture?e.uniforms[s]={type:"t",value:o.toJSON(t).uuid}:o&&o.isColor?e.uniforms[s]={type:"c",value:o.getHex()}:o&&o.isVector2?e.uniforms[s]={type:"v2",value:o.toArray()}:o&&o.isVector3?e.uniforms[s]={type:"v3",value:o.toArray()}:o&&o.isVector4?e.uniforms[s]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?e.uniforms[s]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?e.uniforms[s]={type:"m4",value:o.toArray()}:e.uniforms[s]={value:o}}Object.keys(this.defines).length>0&&(e.defines=this.defines),e.vertexShader=this.vertexShader,e.fragmentShader=this.fragmentShader,e.lights=this.lights,e.clipping=this.clipping;let i={};for(let s in this.extensions)this.extensions[s]===!0&&(i[s]=!0);return Object.keys(i).length>0&&(e.extensions=i),e}fromJSON(t,e){if(super.fromJSON(t,e),t.uniforms!==void 0)for(let i in t.uniforms){let s=t.uniforms[i];switch(this.uniforms[i]={},s.type){case"t":this.uniforms[i].value=e[s.value]||null;break;case"c":this.uniforms[i].value=new fe().setHex(s.value);break;case"v2":this.uniforms[i].value=new Mt().fromArray(s.value);break;case"v3":this.uniforms[i].value=new Y().fromArray(s.value);break;case"v4":this.uniforms[i].value=new Fe().fromArray(s.value);break;case"m3":this.uniforms[i].value=new ce().fromArray(s.value);break;case"m4":this.uniforms[i].value=new Ie().fromArray(s.value);break;default:this.uniforms[i].value=s.value}}if(t.defines!==void 0&&(this.defines=t.defines),t.vertexShader!==void 0&&(this.vertexShader=t.vertexShader),t.fragmentShader!==void 0&&(this.fragmentShader=t.fragmentShader),t.glslVersion!==void 0&&(this.glslVersion=t.glslVersion),t.extensions!==void 0)for(let i in t.extensions)this.extensions[i]=t.extensions[i];return t.lights!==void 0&&(this.lights=t.lights),t.clipping!==void 0&&(this.clipping=t.clipping),this}},Ja=class extends Fn{constructor(t){super(t),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},ii=class extends vi{constructor(t){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new fe(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new fe(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Lo,this.normalScale=new Mt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new Un,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.defines={STANDARD:""},this.color.copy(t.color),this.roughness=t.roughness,this.metalness=t.metalness,this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.roughnessMap=t.roughnessMap,this.metalnessMap=t.metalnessMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.envMapIntensity=t.envMapIntensity,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},mo=class extends ii{constructor(t){super(),this.isMeshPhysicalMaterial=!0,this.defines={STANDARD:"",PHYSICAL:""},this.type="MeshPhysicalMaterial",this.anisotropyRotation=0,this.anisotropyMap=null,this.clearcoatMap=null,this.clearcoatRoughness=0,this.clearcoatRoughnessMap=null,this.clearcoatNormalScale=new Mt(1,1),this.clearcoatNormalMap=null,this.diffuseRoughnessMap=null,this.ior=1.5,Object.defineProperty(this,"reflectivity",{get:function(){return xe(2.5*(this.ior-1)/(this.ior+1),0,1)},set:function(e){this.ior=(1+.4*e)/(1-.4*e)}}),this.iridescenceMap=null,this.iridescenceIOR=1.3,this.iridescenceThicknessMinimum=100,this.iridescenceThicknessMaximum=400,this.iridescenceThicknessMap=null,this.sheenColor=new fe(0),this.sheenColorMap=null,this.sheenRoughness=1,this.sheenRoughnessMap=null,this.transmissionMap=null,this.thickness=0,this.thicknessMap=null,this.attenuationDistance=1/0,this.attenuationColor=new fe(1,1,1),this.specularIntensity=1,this.specularIntensityMap=null,this.specularColor=new fe(1,1,1),this.specularColorMap=null,this._anisotropy=0,this._clearcoat=0,this._diffuseRoughness=0,this._dispersion=0,this._iridescence=0,this._retroreflectivity=0,this._sheen=0,this._transmission=0,this.setValues(t)}get anisotropy(){return this._anisotropy}set anisotropy(t){this._anisotropy>0!=t>0&&this.version++,this._anisotropy=t}get clearcoat(){return this._clearcoat}set clearcoat(t){this._clearcoat>0!=t>0&&this.version++,this._clearcoat=t}get diffuseRoughness(){return this._diffuseRoughness}set diffuseRoughness(t){this._diffuseRoughness>0!=t>0&&this.version++,this._diffuseRoughness=t}get iridescence(){return this._iridescence}set iridescence(t){this._iridescence>0!=t>0&&this.version++,this._iridescence=t}get dispersion(){return this._dispersion}set dispersion(t){this._dispersion>0!=t>0&&this.version++,this._dispersion=t}get retroreflectivity(){return this._retroreflectivity}set retroreflectivity(t){this._retroreflectivity>0!=t>0&&this.version++,this._retroreflectivity=t}get sheen(){return this._sheen}set sheen(t){this._sheen>0!=t>0&&this.version++,this._sheen=t}get transmission(){return this._transmission}set transmission(t){this._transmission>0!=t>0&&this.version++,this._transmission=t}get iridescenceThicknessRange(){return ms('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),[this.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum]}set iridescenceThicknessRange(t){ms('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),this.iridescenceThicknessMinimum=t[0],this.iridescenceThicknessMaximum=t[1]}copy(t){return super.copy(t),this.defines={STANDARD:"",PHYSICAL:""},this.anisotropy=t.anisotropy,this.anisotropyRotation=t.anisotropyRotation,this.anisotropyMap=t.anisotropyMap,this.clearcoat=t.clearcoat,this.clearcoatMap=t.clearcoatMap,this.clearcoatRoughness=t.clearcoatRoughness,this.clearcoatRoughnessMap=t.clearcoatRoughnessMap,this.clearcoatNormalMap=t.clearcoatNormalMap,this.clearcoatNormalScale.copy(t.clearcoatNormalScale),this.diffuseRoughness=t.diffuseRoughness,this.diffuseRoughnessMap=t.diffuseRoughnessMap,this.dispersion=t.dispersion,this.ior=t.ior,this.iridescence=t.iridescence,this.iridescenceMap=t.iridescenceMap,this.iridescenceIOR=t.iridescenceIOR,this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum,this.iridescenceThicknessMap=t.iridescenceThicknessMap,this.retroreflectivity=t.retroreflectivity,this.sheen=t.sheen,this.sheenColor.copy(t.sheenColor),this.sheenColorMap=t.sheenColorMap,this.sheenRoughness=t.sheenRoughness,this.sheenRoughnessMap=t.sheenRoughnessMap,this.transmission=t.transmission,this.transmissionMap=t.transmissionMap,this.thickness=t.thickness,this.thicknessMap=t.thicknessMap,this.attenuationDistance=t.attenuationDistance,this.attenuationColor.copy(t.attenuationColor),this.specularIntensity=t.specularIntensity,this.specularIntensityMap=t.specularIntensityMap,this.specularColor.copy(t.specularColor),this.specularColorMap=t.specularColorMap,this}};var Ms=class extends vi{constructor(t){super(),this.isMeshLambertMaterial=!0,this.type="MeshLambertMaterial",this.color=new fe(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new fe(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Lo,this.normalScale=new Mt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new Un,this.combine=ul,this.reflectivity=1,this.envMapIntensity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.envMapIntensity=t.envMapIntensity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},Ka=class extends vi{constructor(t){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=Qf,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(t)}copy(t){return super.copy(t),this.depthPacking=t.depthPacking,this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this}},Qa=class extends vi{constructor(t){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(t)}copy(t){return super.copy(t),this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this}};function Qs(n,t){return!n||n.constructor===t?n:typeof t.BYTES_PER_ELEMENT=="number"?new t(n):Array.prototype.slice.call(n)}function Ta(n){return n!==void 0&&n.inTangents!==void 0&&n.outTangents!==void 0}var $i=class{constructor(t,e,i,s){this.parameterPositions=t,this._cachedIndex=0,this.resultBuffer=s!==void 0?s:new e.constructor(i),this.sampleValues=e,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(t){let e=this.parameterPositions,i=this._cachedIndex,s=e[i],r=e[i-1];n:{t:{let o;e:{i:if(!(t<s)){for(let a=i+2;;){if(s===void 0){if(t<r)break i;return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(r=s,s=e[++i],t<s)break t}o=e.length;break e}if(!(t>=r)){let a=e[1];t<a&&(i=2,r=a);for(let l=i-2;;){if(r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===l)break;if(s=r,r=e[--i-1],t>=r)break t}o=i,i=0;break e}break n}for(;i<o;){let a=i+o>>>1;t<e[a]?o=a:i=a+1}if(s=e[i],r=e[i-1],r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(s===void 0)return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,r,s)}return this.interpolate_(i,r,t,s)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(t){let e=this.resultBuffer,i=this.sampleValues,s=this.valueSize,r=t*s;for(let o=0;o!==s;++o)e[o]=i[r+o];return e}interpolate_(){throw new Error("THREE.Interpolant: Call to abstract method.")}intervalChanged_(){}},ja=class extends $i{constructor(t,e,i,s){super(t,e,i,s),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:uh,endingEnd:uh}}intervalChanged_(t,e,i){let s=this.parameterPositions,r=t-2,o=t+1,a=s[r],l=s[o];if(a===void 0)switch(this.getSettings_().endingStart){case fh:r=t,a=2*e-i;break;case dh:r=s.length-2,a=e+s[r]-s[r+1];break;default:r=t,a=i}if(l===void 0)switch(this.getSettings_().endingEnd){case fh:o=t,l=2*i-e;break;case dh:o=1,l=i+s[1]-s[0];break;default:o=t-1,l=e}let c=(i-e)*.5,h=this.valueSize;this._weightPrev=c/(e-a),this._weightNext=c/(l-i),this._offsetPrev=r*h,this._offsetNext=o*h}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this._offsetPrev,d=this._offsetNext,u=this._weightPrev,f=this._weightNext,_=(i-e)/(s-e),M=_*_,m=M*_,g=-u*m+2*u*M-u*_,x=(1+u)*m+(-1.5-2*u)*M+(-.5+u)*_+1,w=(-1-f)*m+(1.5+f)*M+.5*_,v=f*m-f*M;for(let R=0;R!==a;++R)r[R]=g*o[h+R]+x*o[c+R]+w*o[l+R]+v*o[d+R];return r}},tl=class extends $i{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=(i-e)/(s-e),d=1-h;for(let u=0;u!==a;++u)r[u]=o[c+u]*d+o[l+u]*h;return r}},el=class extends $i{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t){return this.copySampleValue_(t-1)}},nl=class extends $i{interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this.inTangents,d=this.outTangents;if(!h||!d){let _=(i-e)/(s-e),M=1-_;for(let m=0;m!==a;++m)r[m]=o[c+m]*M+o[l+m]*_;return r}let u=a*2,f=t-1;for(let _=0;_!==a;++_){let M=o[c+_],m=o[l+_],g=f*u+_*2,x=d[g],w=d[g+1],v=t*u+_*2,R=h[v],T=h[v+1],p=tg(i,e,x,R,s);r[_]=xd(p,M,w,T,m)}return r}};function xd(n,t,e,i,s){let r=1-n;return r*r*r*t+3*r*r*n*e+3*r*n*n*i+n*n*n*s}function jm(n,t,e,i,s){let r=1-n;return 3*r*r*(e-t)+6*r*n*(i-e)+3*n*n*(s-i)}function tg(n,t,e,i,s){let r=(n-t)/(s-t);for(let o=0;o<8;o++){let a=xd(r,t,e,i,s)-n;if(Math.abs(a)<1e-10)break;let l=jm(r,t,e,i,s);if(Math.abs(l)<1e-10)break;r=Math.max(0,Math.min(1,r-a/l))}return r}var En=class{constructor(t,e,i,s){if(t===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(e===void 0||e.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+t);this.name=t,this.times=Qs(e,this.TimeBufferType),this.values=Qs(i,this.ValueBufferType),this.setInterpolation(s||this.DefaultInterpolation)}static toJSON(t){let e=t.constructor,i;if(e.toJSON!==this.toJSON)i=e.toJSON(t);else{i={name:t.name,times:Qs(t.times,Array),values:Qs(t.values,Array)};let s=t.getInterpolation();s!==t.DefaultInterpolation&&(i.interpolation=s),Ta(t.settings)&&(i.settings={inTangents:Qs(t.settings.inTangents,Array),outTangents:Qs(t.settings.outTangents,Array)})}return i.type=t.ValueTypeName,i}InterpolantFactoryMethodDiscrete(t){return new el(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodLinear(t){return new tl(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodSmooth(t){return new ja(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodBezier(t){let e=new nl(this.times,this.values,this.getValueSize(),t);return this.settings&&(e.inTangents=this.settings.inTangents,e.outTangents=this.settings.outTangents),e}setInterpolation(t){let e;switch(t){case Gr:e=this.InterpolantFactoryMethodDiscrete;break;case Ba:e=this.InterpolantFactoryMethodLinear;break;case Ra:e=this.InterpolantFactoryMethodSmooth;break;case hh:e=this.InterpolantFactoryMethodBezier;break}if(e===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(t!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return ee("KeyframeTrack:",i),this}return this.createInterpolant=e,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return Gr;case this.InterpolantFactoryMethodLinear:return Ba;case this.InterpolantFactoryMethodSmooth:return Ra;case this.InterpolantFactoryMethodBezier:return hh}}getValueSize(){return this.values.length/this.times.length}shift(t){if(t!==0){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]+=t;Ta(this.settings)&&(vf(this.settings.inTangents,t),vf(this.settings.outTangents,t))}return this}scale(t){if(t!==1){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]*=t;Ta(this.settings)&&(Mf(this.settings.inTangents,t),Mf(this.settings.outTangents,t))}return this}trim(t,e){let i=this.times,s=i.length,r=0,o=s-1;for(;r!==s&&i[r]<t;)++r;for(;o!==-1&&i[o]>e;)--o;if(++o,r!==0||o!==s){r>=o&&(o=Math.max(o,1),r=o-1);let a=this.getValueSize();this.times=i.slice(r,o),this.values=this.values.slice(r*a,o*a)}return this}validate(){let t=!0,e=this.getValueSize();e-Math.floor(e)!==0&&(se("KeyframeTrack: Invalid value size in track.",this),t=!1);let i=this.times,s=this.values,r=i.length;r===0&&(se("KeyframeTrack: Track is empty.",this),t=!1);let o=null;for(let a=0;a!==r;a++){let l=i[a];if(typeof l=="number"&&isNaN(l)){se("KeyframeTrack: Time is not a valid number.",this,a,l),t=!1;break}if(o!==null&&o>l){se("KeyframeTrack: Out of order keys.",this,a,l,o),t=!1;break}o=l}if(s!==void 0&&tm(s))for(let a=0,l=s.length;a!==l;++a){let c=s[a];if(isNaN(c)){se("KeyframeTrack: Value is not a valid number.",this,a,c),t=!1;break}}return t}optimize(){let t=this.times.slice(),e=this.values.slice(),i=this.getValueSize(),s=this.getInterpolation()===Ra,r=t.length-1,o=1;for(let a=1;a<r;++a){let l=!1,c=t[a],h=t[a+1];if(c!==h&&(a!==1||c!==t[0]))if(s)l=!0;else{let d=a*i,u=d-i,f=d+i;for(let _=0;_!==i;++_){let M=e[d+_];if(M!==e[u+_]||M!==e[f+_]){l=!0;break}}}if(l){if(a!==o){t[o]=t[a];let d=a*i,u=o*i;for(let f=0;f!==i;++f)e[u+f]=e[d+f]}++o}}if(r>0){t[o]=t[r];for(let a=r*i,l=o*i,c=0;c!==i;++c)e[l+c]=e[a+c];++o}return o!==t.length?(this.times=t.slice(0,o),this.values=e.slice(0,o*i)):(this.times=t,this.values=e),this}clone(){let t=this.times.slice(),e=this.values.slice(),i=this.constructor,s=new i(this.name,t,e);return s.createInterpolant=this.createInterpolant,Ta(this.settings)&&(s.settings={inTangents:this.settings.inTangents.slice(),outTangents:this.settings.outTangents.slice()}),s}};function vf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]+=t}function Mf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]*=t}En.prototype.ValueTypeName="";En.prototype.TimeBufferType=Float32Array;En.prototype.ValueBufferType=Float32Array;En.prototype.DefaultInterpolation=Ba;var Zi=class extends En{constructor(t,e,i){super(t,e,i)}};Zi.prototype.ValueTypeName="bool";Zi.prototype.ValueBufferType=Array;Zi.prototype.DefaultInterpolation=Gr;Zi.prototype.InterpolantFactoryMethodLinear=void 0;Zi.prototype.InterpolantFactoryMethodSmooth=void 0;var il=class extends En{constructor(t,e,i,s){super(t,e,i,s)}};il.prototype.ValueTypeName="color";var sl=class extends En{constructor(t,e,i,s){super(t,e,i,s)}};sl.prototype.ValueTypeName="number";var rl=class extends $i{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=(i-e)/(s-e),c=t*a;for(let h=c+a;c!==h;c+=4)mn.slerpFlat(r,0,o,c-a,o,c,l);return r}},go=class extends En{constructor(t,e,i,s){super(t,e,i,s)}InterpolantFactoryMethodLinear(t){return new rl(this.times,this.values,this.getValueSize(),t)}};go.prototype.ValueTypeName="quaternion";go.prototype.InterpolantFactoryMethodSmooth=void 0;var Ji=class extends En{constructor(t,e,i){super(t,e,i)}};Ji.prototype.ValueTypeName="string";Ji.prototype.ValueBufferType=Array;Ji.prototype.DefaultInterpolation=Gr;Ji.prototype.InterpolantFactoryMethodLinear=void 0;Ji.prototype.InterpolantFactoryMethodSmooth=void 0;var ol=class extends En{constructor(t,e,i,s){super(t,e,i,s)}};ol.prototype.ValueTypeName="vector";var al=class{constructor(t,e,i){let s=this,r=!1,o=0,a=0,l,c=[];this.onStart=void 0,this.onLoad=t,this.onProgress=e,this.onError=i,this._abortController=null,this.itemStart=function(h){a++,r===!1&&s.onStart!==void 0&&s.onStart(h,o,a),r=!0},this.itemEnd=function(h){o++,s.onProgress!==void 0&&s.onProgress(h,o,a),o===a&&(r=!1,s.onLoad!==void 0&&s.onLoad())},this.itemError=function(h){s.onError!==void 0&&s.onError(h)},this.resolveURL=function(h){return h=h.normalize("NFC"),l?l(h):h},this.setURLModifier=function(h){return l=h,this},this.addHandler=function(h,d){return c.push(h,d),this},this.removeHandler=function(h){let d=c.indexOf(h);return d!==-1&&c.splice(d,2),this},this.getHandler=function(h){for(let d=0,u=c.length;d<u;d+=2){let f=c[d],_=c[d+1];if(f.global&&(f.lastIndex=0),f.test(h))return _}return null},this.abort=function(){return this.abortController.abort(),this._abortController=null,this}}get abortController(){return this._abortController||(this._abortController=new AbortController),this._abortController}},yd=new al,ll=class{constructor(t){this.manager=t!==void 0?t:yd,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={},this.priority="auto",this.cache="default",typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}load(){}loadAsync(t,e){let i=this;return new Promise(function(s,r){i.load(t,s,e,r)})}parse(){}setCrossOrigin(t){return this.crossOrigin=t,this}setWithCredentials(t){return this.withCredentials=t,this}setPath(t){return this.path=t,this}setResourcePath(t){return this.resourcePath=t,this}setRequestHeader(t){return this.requestHeader=t,this}setPriority(t){return this.priority=t,this}setCache(t){return this.cache=t,this}abort(){return this}};ll.DEFAULT_MATERIAL_NAME="__DEFAULT";var _o=class extends qe{static registerNode(t){this.prototype._lightNode=t}constructor(t,e=1){super(),this.isLight=!0,this.type="Light",this.color=new fe(t),this.intensity=e}copy(t,e){return super.copy(t,e),this.color.copy(t.color),this.intensity=t.intensity,this}toJSON(t){let e=super.toJSON(t);return e.object.color=this.color.getHex(),e.object.intensity=this.intensity,e}};var ch=new Ie,Sf=new Y,bf=new Y,xo=class{constructor(t){this.camera=t,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new Mt(512,512),this.mapType=_n,this.map=null,this.mapPass=null,this.matrix=new Ie,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new Xi,this._frameExtents=new Mt(1,1),this._viewportCount=1,this._viewports=[new Fe(0,0,1,1)]}getViewportCount(){return this._viewportCount}getCamera(){return this.camera}getFrustum(){return this._frustum}updateMatrices(t){let e=this.camera;Sf.setFromMatrixPosition(t.matrixWorld),e.position.copy(Sf),bf.setFromMatrixPosition(t.target.matrixWorld),e.lookAt(bf),e.updateMatrixWorld(),this._updateMatrix(e,this.matrix,this._frustum)}_updateMatrix(t,e,i,s){ch.multiplyMatrices(t.projectionMatrix,t.matrixWorldInverse),i.setFromProjectionMatrix(ch,t.coordinateSystem,t.reversedDepth);let r=this._frameExtents,o=s?s.z/r.x:1,a=s?s.w/r.y:1,l=s?s.x/r.x:0,c=s?s.y/r.y:0;t.coordinateSystem===sr||t.reversedDepth?e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,1,0,0,0,0,1):e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,.5,.5,0,0,0,1),e.multiply(ch)}getViewport(t){return this._viewports[t]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(t){return this.camera=t.camera.clone(),this.intensity=t.intensity,this.bias=t.bias,this.radius=t.radius,this.autoUpdate=t.autoUpdate,this.needsUpdate=t.needsUpdate,this.normalBias=t.normalBias,this.blurSamples=t.blurSamples,this.mapSize.copy(t.mapSize),this.mapType=t.mapType,this.biasNode=t.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let t={};return t.intensity=this.intensity,t.bias=this.bias,t.normalBias=this.normalBias,t.radius=this.radius,t.blurSamples=this.blurSamples,t.mapSize=this.mapSize.toArray(),t.mapType=this.mapType,t.camera=this.camera.toJSON(!1).object,delete t.camera.matrix,t}},Ea=new Y,Aa=new mn,Qn=new Y,yo=class extends qe{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new Ie,this.projectionMatrix=new Ie,this.projectionMatrixInverse=new Ie,this.coordinateSystem=Nn,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(t,e){return super.copy(t,e),this.matrixWorldInverse.copy(t.matrixWorldInverse),this.projectionMatrix.copy(t.projectionMatrix),this.projectionMatrixInverse.copy(t.projectionMatrixInverse),this.coordinateSystem=t.coordinateSystem,this}getWorldDirection(t){return super.getWorldDirection(t).negate()}updateMatrixWorld(t){super.updateMatrixWorld(t),this.matrixWorld.decompose(Ea,Aa,Qn),Qn.x===1&&Qn.y===1&&Qn.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ea,Aa,Qn.set(1,1,1)).invert()}updateWorldMatrix(t,e,i=!1){super.updateWorldMatrix(t,e,i),this.matrixWorld.decompose(Ea,Aa,Qn),Qn.x===1&&Qn.y===1&&Qn.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ea,Aa,Qn.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},Hi=new Y,wf=new Mt,Tf=new Mt,ln=class extends yo{constructor(t=50,e=1,i=.1,s=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=t,this.zoom=1,this.near=i,this.far=s,this.focus=10,this.aspect=e,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.fov=t.fov,this.zoom=t.zoom,this.near=t.near,this.far=t.far,this.focus=t.focus,this.aspect=t.aspect,this.view=t.view===null?null:Object.assign({},t.view),this.filmGauge=t.filmGauge,this.filmOffset=t.filmOffset,this}setFocalLength(t){let e=.5*this.getFilmHeight()/t;this.fov=ka*2*Math.atan(e),this.updateProjectionMatrix()}getFocalLength(){let t=Math.tan(kc*.5*this.fov);return .5*this.getFilmHeight()/t}getEffectiveFOV(){return ka*2*Math.atan(Math.tan(kc*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(t,e,i){Hi.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),e.set(Hi.x,Hi.y).multiplyScalar(-t/Hi.z),Hi.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(Hi.x,Hi.y).multiplyScalar(-t/Hi.z)}getViewSize(t,e){return this.getViewBounds(t,wf,Tf),e.subVectors(Tf,wf)}setViewOffset(t,e,i,s,r,o){this.aspect=t/e,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=this.near,e=t*Math.tan(kc*.5*this.fov)/this.zoom,i=2*e,s=this.aspect*i,r=-.5*s,o=this.view;if(this.view!==null&&this.view.enabled){let l=o.fullWidth,c=o.fullHeight;r+=o.offsetX*s/l,e-=o.offsetY*i/c,s*=o.width/l,i*=o.height/c}let a=this.filmOffset;a!==0&&(r+=t*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(r,r+s,e,e-i,t,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.fov=this.fov,e.object.zoom=this.zoom,e.object.near=this.near,e.object.far=this.far,e.object.focus=this.focus,e.object.aspect=this.aspect,this.view!==null&&(e.object.view=Object.assign({},this.view)),e.object.filmGauge=this.filmGauge,e.object.filmOffset=this.filmOffset,e}};var xh=class extends xo{constructor(){super(new ln(90,1,.5,500)),this.isPointLightShadow=!0}},vo=class extends _o{constructor(t,e,i=0,s=2){super(t,e),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=s,this.shadow=new xh}get power(){return this.intensity*4*Math.PI}set power(t){this.intensity=t/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(t,e){return super.copy(t,e),this.distance=t.distance,this.decay=t.decay,this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.distance=this.distance,e.object.decay=this.decay,e.object.shadow=this.shadow.toJSON(),e}},Ss=class extends yo{constructor(t=-1,e=1,i=1,s=-1,r=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=t,this.right=e,this.top=i,this.bottom=s,this.near=r,this.far=o,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.left=t.left,this.right=t.right,this.top=t.top,this.bottom=t.bottom,this.near=t.near,this.far=t.far,this.zoom=t.zoom,this.view=t.view===null?null:Object.assign({},t.view),this}setViewOffset(t,e,i,s,r,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=(this.right-this.left)/(2*this.zoom),e=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,s=(this.top+this.bottom)/2,r=i-t,o=i+t,a=s+e,l=s-e;if(this.view!==null&&this.view.enabled){let c=(this.right-this.left)/this.view.fullWidth/this.zoom,h=(this.top-this.bottom)/this.view.fullHeight/this.zoom;r+=c*this.view.offsetX,o=r+c*this.view.width,a-=h*this.view.offsetY,l=a-h*this.view.height}this.projectionMatrix.makeOrthographic(r,o,a,l,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.zoom=this.zoom,e.object.left=this.left,e.object.right=this.right,e.object.top=this.top,e.object.bottom=this.bottom,e.object.near=this.near,e.object.far=this.far,this.view!==null&&(e.object.view=Object.assign({},this.view)),e}},yh=class extends xo{constructor(){super(new Ss(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},Mo=class extends _o{constructor(t,e){super(t,e),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(qe.DEFAULT_UP),this.updateMatrix(),this.target=new qe,this.shadow=new yh}dispose(){super.dispose(),this.shadow.dispose()}copy(t){return super.copy(t),this.target=t.target.clone(),this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.shadow=this.shadow.toJSON(),e.object.target=this.target.uuid,e}};var js=-90,tr=1,hr=class extends qe{constructor(t,e,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let s=new ln(js,tr,t,e);s.layers=this.layers,this.add(s);let r=new ln(js,tr,t,e);r.layers=this.layers,this.add(r);let o=new ln(js,tr,t,e);o.layers=this.layers,this.add(o);let a=new ln(js,tr,t,e);a.layers=this.layers,this.add(a);let l=new ln(js,tr,t,e);l.layers=this.layers,this.add(l);let c=new ln(js,tr,t,e);c.layers=this.layers,this.add(c)}updateCoordinateSystem(){let t=this.coordinateSystem,e=this.children.concat(),[i,s,r,o,a,l]=e;for(let c of e)this.remove(c);if(t===Nn)i.up.set(0,1,0),i.lookAt(1,0,0),s.up.set(0,1,0),s.lookAt(-1,0,0),r.up.set(0,0,-1),r.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),l.up.set(0,1,0),l.lookAt(0,0,-1);else if(t===sr)i.up.set(0,-1,0),i.lookAt(-1,0,0),s.up.set(0,-1,0),s.lookAt(1,0,0),r.up.set(0,0,1),r.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),l.up.set(0,-1,0),l.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+t);for(let c of e)this.add(c),c.updateMatrixWorld()}update(t,e){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:s}=this;this.coordinateSystem!==t.coordinateSystem&&(this.coordinateSystem=t.coordinateSystem,this.updateCoordinateSystem());let[r,o,a,l,c,h]=this.children,d=t.getRenderTarget(),u=t.getActiveCubeFace(),f=t.getActiveMipmapLevel(),_=t.xr.enabled;t.xr.enabled=!1;let M=i.texture.mipmapsAutoUpdate;i.texture.mipmapsAutoUpdate=!1;let m=!1;t.isWebGLRenderer===!0?m=t.state.buffers.depth.getReversed():m=t.reversedDepthBuffer,t.setRenderTarget(i,0,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,r),t.setRenderTarget(i,1,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,o),t.setRenderTarget(i,2,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,a),t.setRenderTarget(i,3,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,l),t.setRenderTarget(i,4,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,c),i.texture.mipmapsAutoUpdate=M,t.setRenderTarget(i,5,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,h),t.setRenderTarget(d,u,f),t.xr.enabled=_,i.texture.needsPMREMUpdate=!0}},cl=class extends ln{constructor(t=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=t,this.perCameraFrustumCulled=!1}};var Jh="\\[\\]\\.:\\/",eg=new RegExp("["+Jh+"]","g"),Kh="[^"+Jh+"]",ng="[^"+Jh.replace("\\.","")+"]",ig=/((?:WC+[\/:])*)/.source.replace("WC",Kh),sg=/(WCOD+)?/.source.replace("WCOD",ng),rg=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",Kh),og=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",Kh),ag=new RegExp("^"+ig+sg+rg+og+"$"),lg=["material","materials","bones","map"],vh=class{constructor(t,e,i){let s=i||Ue.parseTrackName(e);this._targetGroup=t,this._bindings=t.subscribe_(e,s)}getValue(t,e){this.bind();let i=this._targetGroup.nCachedObjects_,s=this._bindings[i];s!==void 0&&s.getValue(t,e)}setValue(t,e){let i=this._bindings;for(let s=this._targetGroup.nCachedObjects_,r=i.length;s!==r;++s)i[s].setValue(t,e)}bind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].bind()}unbind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].unbind()}},Ue=class n{constructor(t,e,i){this.path=e,this.parsedPath=i||n.parseTrackName(e),this.node=n.findNode(t,this.parsedPath.nodeName),this.rootNode=t,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(t,e,i){return t&&t.isAnimationObjectGroup?new n.Composite(t,e,i):new n(t,e,i)}static sanitizeNodeName(t){return t.replace(/\s/g,"_").replace(eg,"")}static parseTrackName(t){let e=ag.exec(t);if(e===null)throw new Error("THREE.PropertyBinding: Cannot parse trackName: "+t);let i={nodeName:e[2],objectName:e[3],objectIndex:e[4],propertyName:e[5],propertyIndex:e[6]},s=i.nodeName&&i.nodeName.lastIndexOf(".");if(s!==void 0&&s!==-1){let r=i.nodeName.substring(s+1);lg.indexOf(r)!==-1&&(i.nodeName=i.nodeName.substring(0,s),i.objectName=r)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("THREE.PropertyBinding: can not parse propertyName from trackName: "+t);return i}static findNode(t,e){if(e===void 0||e===""||e==="."||e===-1||e===t.name||e===t.uuid)return t;if(t.skeleton){let i=t.skeleton.getBoneByName(e);if(i!==void 0)return i}if(t.children){let i=function(r){for(let o=0;o<r.length;o++){let a=r[o];if(a.name===e||a.uuid===e)return a;let l=i(a.children);if(l)return l}return null},s=i(t.children);if(s)return s}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(t,e){t[e]=this.targetObject[this.propertyName]}_getValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)t[e++]=i[s]}_getValue_arrayElement(t,e){t[e]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(t,e){this.resolvedProperty.toArray(t,e)}_setValue_direct(t,e){this.targetObject[this.propertyName]=t[e]}_setValue_direct_setNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++]}_setValue_array_setNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(t,e){this.resolvedProperty[this.propertyIndex]=t[e]}_setValue_arrayElement_setNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(t,e){this.resolvedProperty.fromArray(t,e)}_setValue_fromArray_setNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(t,e){this.bind(),this.getValue(t,e)}_setValue_unbound(t,e){this.bind(),this.setValue(t,e)}bind(){let t=this.node,e=this.parsedPath,i=e.objectName,s=e.propertyName,r=e.propertyIndex;if(t||(t=n.findNode(this.rootNode,e.nodeName),this.node=t),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!t){ee("PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let c=e.objectIndex;switch(i){case"materials":if(!t.material){se("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.materials){se("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}t=t.material.materials;break;case"bones":if(!t.skeleton){se("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}t=t.skeleton.bones;for(let h=0;h<t.length;h++)if(t[h].name===c){c=h;break}break;case"map":if("map"in t){t=t.map;break}if(!t.material){se("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.map){se("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}t=t.material.map;break;default:if(t[i]===void 0){se("PropertyBinding: Can not bind to objectName of node undefined.",this);return}t=t[i]}if(c!==void 0){if(t[c]===void 0){se("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,t);return}t=t[c]}}let o=t[s];if(o===void 0){let c=e.nodeName;se("PropertyBinding: Trying to update property for track: "+c+"."+s+" but it wasn't found.",t);return}let a=this.Versioning.None;this.targetObject=t,t.isMaterial===!0?a=this.Versioning.NeedsUpdate:t.isObject3D===!0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let l=this.BindingType.Direct;if(r!==void 0){if(s==="morphTargetInfluences"){if(!t.geometry){se("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!t.geometry.morphAttributes){se("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}t.morphTargetDictionary[r]!==void 0&&(r=t.morphTargetDictionary[r])}l=this.BindingType.ArrayElement,this.resolvedProperty=o,this.propertyIndex=r}else o.fromArray!==void 0&&o.toArray!==void 0?(l=this.BindingType.HasFromToArray,this.resolvedProperty=o):Array.isArray(o)?(l=this.BindingType.EntireArray,this.resolvedProperty=o):this.propertyName=s;this.getValue=this.GetterByBindingType[l],this.setValue=this.SetterByBindingTypeAndVersioning[l][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};Ue.Composite=vh;Ue.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};Ue.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};Ue.prototype.GetterByBindingType=[Ue.prototype._getValue_direct,Ue.prototype._getValue_array,Ue.prototype._getValue_arrayElement,Ue.prototype._getValue_toArray];Ue.prototype.SetterByBindingTypeAndVersioning=[[Ue.prototype._setValue_direct,Ue.prototype._setValue_direct_setNeedsUpdate,Ue.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[Ue.prototype._setValue_array,Ue.prototype._setValue_array_setNeedsUpdate,Ue.prototype._setValue_array_setMatrixWorldNeedsUpdate],[Ue.prototype._setValue_arrayElement,Ue.prototype._setValue_arrayElement_setNeedsUpdate,Ue.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[Ue.prototype._setValue_fromArray,Ue.prototype._setValue_fromArray_setNeedsUpdate,Ue.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var Vv=new Float32Array(1);var Ef=new Ie,So=class{constructor(t,e,i=0,s=1/0){this.ray=new Zr(t,e),this.near=i,this.far=s,this.camera=null,this.layers=new or,this.params={Mesh:{},Line:{threshold:1},LOD:{},Points:{threshold:1},Sprite:{}}}set(t,e){this.ray.set(t,e)}setFromCamera(t,e){e.isPerspectiveCamera?(this.ray.origin.setFromMatrixPosition(e.matrixWorld),this.ray.direction.set(t.x,t.y,.5).unproject(e).sub(this.ray.origin).normalize(),this.camera=e):e.isOrthographicCamera?(this.ray.origin.set(t.x,t.y,e.projectionMatrix.elements[14]).unproject(e),this.ray.direction.set(0,0,-1).transformDirection(e.matrixWorld),this.camera=e):se("Raycaster: Unsupported camera type: "+e.type)}setFromXRController(t){return Ef.identity().extractRotation(t.matrixWorld),this.ray.origin.setFromMatrixPosition(t.matrixWorld),this.ray.direction.set(0,0,-1).applyMatrix4(Ef),this}intersectObject(t,e=!0,i=[]){return Mh(t,this,i,e),i.sort(Af),i}intersectObjects(t,e=!0,i=[]){for(let s=0,r=t.length;s<r;s++)Mh(t[s],this,i,e);return i.sort(Af),i}};function Af(n,t){return n.distance-t.distance}function Mh(n,t,e,i){let s=!0;if(n.layers.test(t.layers)&&n.raycast(t,e)===!1&&(s=!1),s===!0&&i===!0){let r=n.children;for(let o=0,a=r.length;o<a;o++)Mh(r[o],t,e,!0)}}var iu=class iu{constructor(t,e,i,s){this.elements=[1,0,0,1],t!==void 0&&this.set(t,e,i,s)}identity(){return this.set(1,0,0,1),this}fromArray(t,e=0){for(let i=0;i<4;i++)this.elements[i]=t[i+e];return this}set(t,e,i,s){let r=this.elements;return r[0]=t,r[2]=e,r[1]=i,r[3]=s,this}};iu.prototype.isMatrix2=!0;var Sh=iu;function Qh(n,t,e,i){let s=cg(i);switch(e){case zh:return n*t;case xl:return n*t/s.components*s.byteLength;case yl:return n*t/s.components*s.byteLength;case Qi:return n*t*2/s.components*s.byteLength;case vl:return n*t*2/s.components*s.byteLength;case Hh:return n*t*3/s.components*s.byteLength;case Yn:return n*t*4/s.components*s.byteLength;case Ml:return n*t*4/s.components*s.byteLength;case Eo:case Ao:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case Ro:case Co:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case bl:case Tl:return Math.max(n,16)*Math.max(t,8)/4;case Sl:case wl:return Math.max(n,8)*Math.max(t,8)/2;case El:case Al:case Cl:case Pl:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case Rl:case Po:case Il:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Ll:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Dl:return Math.floor((n+4)/5)*Math.floor((t+3)/4)*16;case Nl:return Math.floor((n+4)/5)*Math.floor((t+4)/5)*16;case Ul:return Math.floor((n+5)/6)*Math.floor((t+4)/5)*16;case Fl:return Math.floor((n+5)/6)*Math.floor((t+5)/6)*16;case Ol:return Math.floor((n+7)/8)*Math.floor((t+4)/5)*16;case Bl:return Math.floor((n+7)/8)*Math.floor((t+5)/6)*16;case kl:return Math.floor((n+7)/8)*Math.floor((t+7)/8)*16;case zl:return Math.floor((n+9)/10)*Math.floor((t+4)/5)*16;case Hl:return Math.floor((n+9)/10)*Math.floor((t+5)/6)*16;case Gl:return Math.floor((n+9)/10)*Math.floor((t+7)/8)*16;case Vl:return Math.floor((n+9)/10)*Math.floor((t+9)/10)*16;case Wl:return Math.floor((n+11)/12)*Math.floor((t+9)/10)*16;case Xl:return Math.floor((n+11)/12)*Math.floor((t+11)/12)*16;case ql:case Yl:case $l:return Math.ceil(n/4)*Math.ceil(t/4)*16;case Zl:case Jl:return Math.ceil(n/4)*Math.ceil(t/4)*8;case Io:case Kl:return Math.ceil(n/4)*Math.ceil(t/4)*16}throw new Error(`Unable to determine texture byte length for ${e} format.`)}function cg(n){switch(n){case _n:case Fh:return{byteLength:1,components:1};case pr:case Oh:case qn:return{byteLength:2,components:1};case gl:case _l:return{byteLength:2,components:4};case Xn:case ml:case On:return{byteLength:4,components:1};case Bh:case kh:return{byteLength:4,components:3}}throw new Error(`THREE.TextureUtils: Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"187"}}));typeof window<"u"&&(window.__THREE__?ee("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="187");function Hd(){let n=null,t=!1,e=null,i=null;function s(r,o){i=n.requestAnimationFrame(s),e(r,o)}return{start:function(){t!==!0&&e!==null&&n!==null&&(i=n.requestAnimationFrame(s),t=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),t=!1},setAnimationLoop:function(r){e=r},setContext:function(r){n=r}}}function ug(n){let t=new WeakMap;function e(a,l){let c=a.array,h=a.usage,d=c.byteLength,u=n.createBuffer();n.bindBuffer(l,u),n.bufferData(l,c,h),a.onUploadCallback();let f;if(c instanceof Float32Array)f=n.FLOAT;else if(typeof Float16Array<"u"&&c instanceof Float16Array)f=n.HALF_FLOAT;else if(c instanceof Uint16Array)a.isFloat16BufferAttribute?f=n.HALF_FLOAT:f=n.UNSIGNED_SHORT;else if(c instanceof Int16Array)f=n.SHORT;else if(c instanceof Uint32Array)f=n.UNSIGNED_INT;else if(c instanceof Int32Array)f=n.INT;else if(c instanceof Int8Array)f=n.BYTE;else if(c instanceof Uint8Array)f=n.UNSIGNED_BYTE;else if(c instanceof Uint8ClampedArray)f=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+c);return{buffer:u,type:f,bytesPerElement:c.BYTES_PER_ELEMENT,version:a.version,size:d}}function i(a,l,c){let h=l.array,d=l.updateRanges;if(n.bindBuffer(c,a),d.length===0)n.bufferSubData(c,0,h);else{d.sort((f,_)=>f.start-_.start);let u=0;for(let f=1;f<d.length;f++){let _=d[u],M=d[f];M.start<=_.start+_.count+1?_.count=Math.max(_.count,M.start+M.count-_.start):(++u,d[u]=M)}d.length=u+1;for(let f=0,_=d.length;f<_;f++){let M=d[f];n.bufferSubData(c,M.start*h.BYTES_PER_ELEMENT,h,M.start,M.count)}l.clearUpdateRanges()}l.onUploadCallback()}function s(a){return a.isInterleavedBufferAttribute&&(a=a.data),t.get(a)}function r(a){a.isInterleavedBufferAttribute&&(a=a.data);let l=t.get(a);l&&(n.deleteBuffer(l.buffer),t.delete(a))}function o(a,l){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let h=t.get(a);(!h||h.version<a.version)&&t.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let c=t.get(a);if(c===void 0)t.set(a,e(a,l));else if(c.version<a.version){if(c.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(c.buffer,a,l),c.version=a.version}}return{get:s,remove:r,update:o}}var fg=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,dg=`#ifdef USE_ALPHAHASH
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
#endif`,pg=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,mg=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,gg=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,_g=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,xg=`#ifdef USE_AOMAP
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
#endif`,yg=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,vg=`#ifdef USE_BATCHING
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
#endif`,Mg=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,Sg=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,bg=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,wg=`float G_BlinnPhong_Implicit( ) {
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
} // validated`,Tg=`#ifdef USE_IRIDESCENCE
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
#endif`,Eg=`#ifdef USE_BUMPMAP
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
#endif`,Ag=`#if NUM_CLIPPING_PLANES > 0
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
#endif`,Rg=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,Cg=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,Pg=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,Ig=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,Lg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,Dg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,Ng=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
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
#endif`,Ug=`#define PI 3.141592653589793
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
} // validated`,Fg=`vec3 transformedNormal = objectNormal;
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
#endif`,Og=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,Bg=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,kg=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,zg=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,Hg="gl_FragColor = linearToOutputTexel( gl_FragColor );",Gg=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,Vg=`#ifdef USE_ENVMAP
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
#endif`,Wg=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	uniform samplerCube envMap;
	#ifdef ENVMAP_TYPE_PMREM
		float roughnessToMip( const in float roughness ) {
			float r = clamp( roughness, 0.0, 1.0 );
			return ENVMAP_MAX_LOD * r * ( 2.0 - r );
		}
	#endif
#endif`,Xg=`#ifdef USE_ENVMAP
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
#endif`,qg=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,Yg=`#ifdef USE_ENVMAP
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
#endif`,$g=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,Zg=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,Jg=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,Kg=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,Qg=`#ifdef USE_GRADIENTMAP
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
}`,jg=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,t0=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,e0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,n0=`uniform bool receiveShadow;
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
#include <lightprobes_pars_fragment>`,i0=`#ifdef USE_ENVMAP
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
#endif`,s0=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,r0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,o0=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,a0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,l0=`PhysicalMaterial material;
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
#endif`,c0=`uniform sampler2D dfgLUT;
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
}`,h0=`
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
#endif`,u0=`#if defined( RE_IndirectDiffuse )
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
#endif`,f0=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,d0=`#if NUM_LIGHT_PROBE_GRIDS > 0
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
#endif`,p0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,m0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,g0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,_0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,x0=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,y0=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,v0=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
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
#endif`,M0=`#if defined( USE_POINTS_UV )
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
#endif`,S0=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,b0=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,w0=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,T0=`#if defined( USE_MORPHCOLORS )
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
#endif`,E0=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,A0=`#ifdef USE_MORPHTARGETS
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
#endif`,R0=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,C0=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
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
vec3 nonPerturbedNormal = normal;`,P0=`#ifdef USE_NORMALMAP_OBJECTSPACE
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
#endif`,I0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,L0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,D0=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
		#ifdef FLIP_SIDED
			vBitangent = - vBitangent;
		#endif
	#endif
#endif`,N0=`#ifdef USE_NORMALMAP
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
#endif`,U0=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,F0=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,O0=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,B0=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,k0=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,z0=`vec3 packNormalToRGB( const in vec3 normal ) {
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
}`,H0=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,G0=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,V0=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,W0=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,X0=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,q0=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,Y0=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,$0=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,Z0=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_SUN_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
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
#endif`,J0=`float getShadowMask() {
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
}`,K0=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,Q0=`#ifdef USE_SKINNING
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
#endif`,j0=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,t_=`#ifdef USE_SKINNING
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
#endif`,e_=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,n_=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,i_=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,s_=`#ifndef saturate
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
vec3 CustomToneMapping( vec3 color ) { return color; }`,r_=`#ifdef USE_TRANSMISSION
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
#endif`,o_=`#ifdef USE_TRANSMISSION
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
#endif`,a_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,l_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,c_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,h_=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,u_=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,f_=`uniform sampler2D t2D;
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
}`,d_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,p_=`uniform float backgroundBlurriness;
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
}`,m_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,g_=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,__=`#include <common>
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
}`,x_=`#if DEPTH_PACKING == 3200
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
}`,y_=`#define DISTANCE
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
}`,v_=`#define DISTANCE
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
}`,M_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,S_=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,b_=`uniform float scale;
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
}`,w_=`uniform vec3 diffuse;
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
}`,T_=`#include <common>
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
}`,E_=`uniform vec3 diffuse;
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
}`,A_=`#define LAMBERT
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
}`,R_=`#define LAMBERT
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
}`,C_=`#define MATCAP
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
}`,P_=`#define MATCAP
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
}`,I_=`#define NORMAL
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
}`,L_=`#define NORMAL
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
}`,D_=`#define PHONG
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
}`,N_=`#define PHONG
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
}`,U_=`#define STANDARD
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
}`,F_=`#define STANDARD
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
}`,O_=`#define TOON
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
}`,B_=`#define TOON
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
}`,k_=`uniform float size;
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
}`,z_=`uniform vec3 diffuse;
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
}`,H_=`#include <common>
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
}`,G_=`uniform vec3 color;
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
}`,V_=`uniform float rotation;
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
}`,W_=`uniform vec3 diffuse;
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
}`,_e={alphahash_fragment:fg,alphahash_pars_fragment:dg,alphamap_fragment:pg,alphamap_pars_fragment:mg,alphatest_fragment:gg,alphatest_pars_fragment:_g,aomap_fragment:xg,aomap_pars_fragment:yg,batching_pars_vertex:vg,batching_vertex:Mg,begin_vertex:Sg,beginnormal_vertex:bg,bsdfs:wg,iridescence_fragment:Tg,bumpmap_pars_fragment:Eg,clipping_planes_fragment:Ag,clipping_planes_pars_fragment:Rg,clipping_planes_pars_vertex:Cg,clipping_planes_vertex:Pg,color_fragment:Ig,color_pars_fragment:Lg,color_pars_vertex:Dg,color_vertex:Ng,common:Ug,defaultnormal_vertex:Fg,displacementmap_pars_vertex:Og,displacementmap_vertex:Bg,emissivemap_fragment:kg,emissivemap_pars_fragment:zg,colorspace_fragment:Hg,colorspace_pars_fragment:Gg,envmap_fragment:Vg,envmap_common_pars_fragment:Wg,envmap_pars_fragment:Xg,envmap_pars_vertex:qg,envmap_physical_pars_fragment:i0,envmap_vertex:Yg,fog_vertex:$g,fog_pars_vertex:Zg,fog_fragment:Jg,fog_pars_fragment:Kg,gradientmap_pars_fragment:Qg,lightmap_pars_fragment:jg,lights_lambert_fragment:t0,lights_lambert_pars_fragment:e0,lights_pars_begin:n0,lights_toon_fragment:s0,lights_toon_pars_fragment:r0,lights_phong_fragment:o0,lights_phong_pars_fragment:a0,lights_physical_fragment:l0,lights_physical_pars_fragment:c0,lights_fragment_begin:h0,lights_fragment_maps:u0,lights_fragment_end:f0,lightprobes_pars_fragment:d0,logdepthbuf_fragment:p0,logdepthbuf_pars_fragment:m0,logdepthbuf_pars_vertex:g0,logdepthbuf_vertex:_0,map_fragment:x0,map_pars_fragment:y0,map_particle_fragment:v0,map_particle_pars_fragment:M0,metalnessmap_fragment:S0,metalnessmap_pars_fragment:b0,morphinstance_vertex:w0,morphcolor_vertex:T0,morphnormal_vertex:E0,morphtarget_pars_vertex:A0,morphtarget_vertex:R0,normal_fragment_begin:C0,normal_fragment_maps:P0,normal_pars_fragment:I0,normal_pars_vertex:L0,normal_vertex:D0,normalmap_pars_fragment:N0,clearcoat_normal_fragment_begin:U0,clearcoat_normal_fragment_maps:F0,clearcoat_pars_fragment:O0,iridescence_pars_fragment:B0,opaque_fragment:k0,packing:z0,premultiplied_alpha_fragment:H0,project_vertex:G0,dithering_fragment:V0,dithering_pars_fragment:W0,roughnessmap_fragment:X0,roughnessmap_pars_fragment:q0,shadowmap_pars_fragment:Y0,shadowmap_pars_vertex:$0,shadowmap_vertex:Z0,shadowmask_pars_fragment:J0,skinbase_vertex:K0,skinning_pars_vertex:Q0,skinning_vertex:j0,skinnormal_vertex:t_,specularmap_fragment:e_,specularmap_pars_fragment:n_,tonemapping_fragment:i_,tonemapping_pars_fragment:s_,transmission_fragment:r_,transmission_pars_fragment:o_,uv_pars_fragment:a_,uv_pars_vertex:l_,uv_vertex:c_,worldpos_vertex:h_,background_vert:u_,background_frag:f_,backgroundCube_vert:d_,backgroundCube_frag:p_,cube_vert:m_,cube_frag:g_,depth_vert:__,depth_frag:x_,distance_vert:y_,distance_frag:v_,equirect_vert:M_,equirect_frag:S_,linedashed_vert:b_,linedashed_frag:w_,meshbasic_vert:T_,meshbasic_frag:E_,meshlambert_vert:A_,meshlambert_frag:R_,meshmatcap_vert:C_,meshmatcap_frag:P_,meshnormal_vert:I_,meshnormal_frag:L_,meshphong_vert:D_,meshphong_frag:N_,meshphysical_vert:U_,meshphysical_frag:F_,meshtoon_vert:O_,meshtoon_frag:B_,points_vert:k_,points_frag:z_,shadow_vert:H_,shadow_frag:G_,sprite_vert:V_,sprite_frag:W_},Ut={common:{diffuse:{value:new fe(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new ce},alphaMap:{value:null},alphaMapTransform:{value:new ce},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new ce}},envmap:{envMap:{value:null},envMapRotation:{value:new ce},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new ce}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new ce}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new ce},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new ce},normalScale:{value:new Mt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new ce},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new ce}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new ce}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new ce}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new fe(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},sunLights:{value:[],properties:{direction:{},color:{}}},sunLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},sunShadowMatrix:{value:[]},sunShadowCascade:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:[]},probesMin:{value:[]},probesMax:{value:[]},probesResolution:{value:[]}},points:{diffuse:{value:new fe(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new ce},alphaTest:{value:0},uvTransform:{value:new ce}},sprite:{diffuse:{value:new fe(16777215)},opacity:{value:1},center:{value:new Mt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new ce},alphaMap:{value:null},alphaMapTransform:{value:new ce},alphaTest:{value:0}}},oi={basic:{uniforms:hn([Ut.common,Ut.specularmap,Ut.envmap,Ut.aomap,Ut.lightmap,Ut.fog]),vertexShader:_e.meshbasic_vert,fragmentShader:_e.meshbasic_frag},lambert:{uniforms:hn([Ut.common,Ut.specularmap,Ut.envmap,Ut.aomap,Ut.lightmap,Ut.emissivemap,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,Ut.fog,Ut.lights,{emissive:{value:new fe(0)},envMapIntensity:{value:1}}]),vertexShader:_e.meshlambert_vert,fragmentShader:_e.meshlambert_frag},phong:{uniforms:hn([Ut.common,Ut.specularmap,Ut.envmap,Ut.aomap,Ut.lightmap,Ut.emissivemap,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,Ut.fog,Ut.lights,{emissive:{value:new fe(0)},specular:{value:new fe(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:_e.meshphong_vert,fragmentShader:_e.meshphong_frag},standard:{uniforms:hn([Ut.common,Ut.envmap,Ut.aomap,Ut.lightmap,Ut.emissivemap,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,Ut.roughnessmap,Ut.metalnessmap,Ut.fog,Ut.lights,{emissive:{value:new fe(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:_e.meshphysical_vert,fragmentShader:_e.meshphysical_frag},toon:{uniforms:hn([Ut.common,Ut.aomap,Ut.lightmap,Ut.emissivemap,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,Ut.gradientmap,Ut.fog,Ut.lights,{emissive:{value:new fe(0)}}]),vertexShader:_e.meshtoon_vert,fragmentShader:_e.meshtoon_frag},matcap:{uniforms:hn([Ut.common,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,Ut.fog,{matcap:{value:null}}]),vertexShader:_e.meshmatcap_vert,fragmentShader:_e.meshmatcap_frag},points:{uniforms:hn([Ut.points,Ut.fog]),vertexShader:_e.points_vert,fragmentShader:_e.points_frag},dashed:{uniforms:hn([Ut.common,Ut.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:_e.linedashed_vert,fragmentShader:_e.linedashed_frag},depth:{uniforms:hn([Ut.common,Ut.displacementmap]),vertexShader:_e.depth_vert,fragmentShader:_e.depth_frag},normal:{uniforms:hn([Ut.common,Ut.bumpmap,Ut.normalmap,Ut.displacementmap,{opacity:{value:1}}]),vertexShader:_e.meshnormal_vert,fragmentShader:_e.meshnormal_frag},sprite:{uniforms:hn([Ut.sprite,Ut.fog]),vertexShader:_e.sprite_vert,fragmentShader:_e.sprite_frag},background:{uniforms:{uvTransform:{value:new ce},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:_e.background_vert,fragmentShader:_e.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new ce}},vertexShader:_e.backgroundCube_vert,fragmentShader:_e.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:_e.cube_vert,fragmentShader:_e.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:_e.equirect_vert,fragmentShader:_e.equirect_frag},distance:{uniforms:hn([Ut.common,Ut.displacementmap,{referencePosition:{value:new Y},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:_e.distance_vert,fragmentShader:_e.distance_frag},shadow:{uniforms:hn([Ut.lights,Ut.fog,{color:{value:new fe(0)},opacity:{value:1}}]),vertexShader:_e.shadow_vert,fragmentShader:_e.shadow_frag}};oi.physical={uniforms:hn([oi.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new ce},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new ce},clearcoatNormalScale:{value:new Mt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new ce},diffuseRoughness:{value:0},diffuseRoughnessMap:{value:null},diffuseRoughnessMapTransform:{value:new ce},dispersion:{value:0},retroreflectivity:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new ce},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new ce},sheen:{value:0},sheenColor:{value:new fe(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new ce},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new ce},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new ce},transmissionSamplerSize:{value:new Mt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new ce},attenuationDistance:{value:0},attenuationColor:{value:new fe(0)},specularColor:{value:new fe(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new ce},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new ce},anisotropyVector:{value:new Mt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new ce}}]),vertexShader:_e.meshphysical_vert,fragmentShader:_e.meshphysical_frag};var Ql={r:0,b:0,g:0},X_=new Ie,Gd=new ce;Gd.set(-1,0,0,0,1,0,0,0,1);function q_(n,t,e,i,s,r){let o=new fe(0),a=s===!0?0:1,l,c,h=null,d=0,u=null;function f(x){let w=x.isScene===!0?x.background:null;if(w&&w.isTexture){let v=x.backgroundBlurriness>0;w=t.get(w,v)}return w}function _(x){let w=!1,v=f(x);v===null?m(o,a):v&&v.isColor&&(m(v,1),w=!0);let R=n.xr.getEnvironmentBlendMode();R==="additive"?e.buffers.color.setClear(0,0,0,1,r):R==="alpha-blend"&&e.buffers.color.setClear(0,0,0,0,r),(n.autoClear||w)&&(e.buffers.depth.setTest(!0),e.buffers.depth.setMask(!0),e.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function M(x,w){let v=f(w);v&&v.isCubeTexture?(c===void 0&&(c=new Se(new Wn(1,1,1),new Fn({name:"BackgroundCubeMaterial",uniforms:As(oi.backgroundCube.uniforms),vertexShader:oi.backgroundCube.vertexShader,fragmentShader:oi.backgroundCube.fragmentShader,side:nn,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),c.geometry.deleteAttribute("uv"),c.onBeforeRender=function(R,T,p){this.matrixWorld.copyPosition(p.matrixWorld)},Object.defineProperty(c.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(c)),c.material.uniforms.envMap.value=v,c.material.uniforms.backgroundBlurriness.value=w.backgroundBlurriness,c.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,c.material.uniforms.backgroundRotation.value.setFromMatrix4(X_.makeRotationFromEuler(w.backgroundRotation)).transpose(),v.isRenderTargetTexture===!1&&c.material.uniforms.backgroundRotation.value.premultiply(Gd),c.material.toneMapped=ve.getTransfer(v.colorSpace)!==Pe,(h!==v||d!==v.version||u!==n.toneMapping)&&(c.material.needsUpdate=!0,h=v,d=v.version,u=n.toneMapping),c.layers.enableAll(),x.unshift(c,c.geometry,c.material,0,0,null)):v&&v.isTexture&&(l===void 0&&(l=new Se(new bi(2,2),new Fn({name:"BackgroundMaterial",uniforms:As(oi.background.uniforms),vertexShader:oi.background.vertexShader,fragmentShader:oi.background.fragmentShader,side:Ki,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),Object.defineProperty(l.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(l)),l.material.uniforms.t2D.value=v,l.material.uniforms.backgroundIntensity.value=w.backgroundIntensity,l.material.toneMapped=ve.getTransfer(v.colorSpace)!==Pe,v.matrixAutoUpdate===!0&&v.updateMatrix(),l.material.uniforms.uvTransform.value.copy(v.matrix),(h!==v||d!==v.version||u!==n.toneMapping)&&(l.material.needsUpdate=!0,h=v,d=v.version,u=n.toneMapping),l.layers.enableAll(),x.unshift(l,l.geometry,l.material,0,0,null))}function m(x,w){x.getRGB(Ql,Zh(n)),e.buffers.color.setClear(Ql.r,Ql.g,Ql.b,w,r)}function g(){c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0),l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0)}return{getClearColor:function(){return o},setClearColor:function(x,w=1){o.set(x),a=w,m(o,a)},getClearAlpha:function(){return a},setClearAlpha:function(x){a=x,m(o,a)},render:_,addToRenderList:M,dispose:g}}function Y_(n,t){let e=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},s=u(null),r=s,o=!1;function a(C,O,H,U,N){let F=!1,L=d(C,U,H,O);r!==L&&(r=L,c(r.object)),F=f(C,U,H,N),F&&_(C,U,H,N),N!==null&&t.update(N,n.ELEMENT_ARRAY_BUFFER),(F||o)&&(o=!1,v(C,O,H,U),N!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,t.get(N).buffer))}function l(){return n.createVertexArray()}function c(C){return n.bindVertexArray(C)}function h(C){return n.deleteVertexArray(C)}function d(C,O,H,U){let N=U.wireframe===!0,F=i[O.id];F===void 0&&(F={},i[O.id]=F);let L=C.isInstancedMesh===!0?C.id:0,q=F[L];q===void 0&&(q={},F[L]=q);let X=q[H.id];X===void 0&&(X={},q[H.id]=X);let tt=X[N];return tt===void 0&&(tt=u(l()),X[N]=tt),tt}function u(C){let O=[],H=[],U=[];for(let N=0;N<e;N++)O[N]=0,H[N]=0,U[N]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:O,enabledAttributes:H,attributeDivisors:U,object:C,attributes:{},index:null}}function f(C,O,H,U){let N=r.attributes,F=O.attributes,L=0,q=H.getAttributes();for(let X in q)if(q[X].location>=0){let ht=N[X],St=F[X];if(St===void 0&&(X==="instanceMatrix"&&C.instanceMatrix&&(St=C.instanceMatrix),X==="instanceColor"&&C.instanceColor&&(St=C.instanceColor)),ht===void 0||ht.attribute!==St||St&&ht.data!==St.data)return!0;L++}return r.attributesNum!==L||r.index!==U}function _(C,O,H,U){let N={},F=O.attributes,L=0,q=H.getAttributes();for(let X in q)if(q[X].location>=0){let ht=F[X];ht===void 0&&(X==="instanceMatrix"&&C.instanceMatrix&&(ht=C.instanceMatrix),X==="instanceColor"&&C.instanceColor&&(ht=C.instanceColor));let St={};St.attribute=ht,ht&&ht.data&&(St.data=ht.data),N[X]=St,L++}r.attributes=N,r.attributesNum=L,r.index=U}function M(){let C=r.newAttributes;for(let O=0,H=C.length;O<H;O++)C[O]=0}function m(C){g(C,0)}function g(C,O){let H=r.newAttributes,U=r.enabledAttributes,N=r.attributeDivisors;H[C]=1,U[C]===0&&(n.enableVertexAttribArray(C),U[C]=1),N[C]!==O&&(n.vertexAttribDivisor(C,O),N[C]=O)}function x(){let C=r.newAttributes,O=r.enabledAttributes;for(let H=0,U=O.length;H<U;H++)O[H]!==C[H]&&(n.disableVertexAttribArray(H),O[H]=0)}function w(C,O,H,U,N,F,L){L===!0?n.vertexAttribIPointer(C,O,H,N,F):n.vertexAttribPointer(C,O,H,U,N,F)}function v(C,O,H,U){M();let N=U.attributes,F=H.getAttributes(),L=O.defaultAttributeValues;for(let q in F){let X=F[q];if(X.location>=0){let tt=N[q];if(tt===void 0&&(q==="instanceMatrix"&&C.instanceMatrix&&(tt=C.instanceMatrix),q==="instanceColor"&&C.instanceColor&&(tt=C.instanceColor)),tt!==void 0){let ht=tt.normalized,St=tt.itemSize,Ft=t.get(tt);if(Ft===void 0)continue;let J=Ft.buffer,Pt=Ft.type,Dt=Ft.bytesPerElement,Ht=Pt===n.INT||Pt===n.UNSIGNED_INT||tt.gpuType===ml;if(tt.isInterleavedBufferAttribute){let Rt=tt.data,Yt=Rt.isInterleavedBuffer===!0?Rt.stride:Rt.itemSize,ye=tt.offset;if(Rt.isInstancedInterleavedBuffer||Rt.isInstancedBufferAttribute){for(let Jt=0;Jt<X.locationSize;Jt++)g(X.location+Jt,Rt.meshPerAttribute);C.isInstancedMesh!==!0&&U._maxInstanceCount===void 0&&(U._maxInstanceCount=Rt.meshPerAttribute*Rt.count)}else for(let Jt=0;Jt<X.locationSize;Jt++)m(X.location+Jt);n.bindBuffer(n.ARRAY_BUFFER,J);for(let Jt=0;Jt<X.locationSize;Jt++)w(X.location+Jt,St/X.locationSize,Pt,ht,Yt*Dt,(ye+St/X.locationSize*Jt)*Dt,Ht)}else{if(tt.isInstancedBufferAttribute){for(let Rt=0;Rt<X.locationSize;Rt++)g(X.location+Rt,tt.meshPerAttribute);C.isInstancedMesh!==!0&&U._maxInstanceCount===void 0&&(U._maxInstanceCount=tt.meshPerAttribute*tt.count)}else for(let Rt=0;Rt<X.locationSize;Rt++)m(X.location+Rt);n.bindBuffer(n.ARRAY_BUFFER,J);for(let Rt=0;Rt<X.locationSize;Rt++)w(X.location+Rt,St/X.locationSize,Pt,ht,St*Dt,St/X.locationSize*Rt*Dt,Ht)}}else if(L!==void 0){let ht=L[q];if(ht!==void 0)switch(ht.length){case 2:n.vertexAttrib2fv(X.location,ht);break;case 3:n.vertexAttrib3fv(X.location,ht);break;case 4:n.vertexAttrib4fv(X.location,ht);break;default:n.vertexAttrib1fv(X.location,ht)}}}}x()}function R(){E();for(let C in i){let O=i[C];for(let H in O){let U=O[H];for(let N in U){let F=U[N];for(let L in F)h(F[L].object),delete F[L];delete U[N]}}delete i[C]}}function T(C){if(i[C.id]===void 0)return;let O=i[C.id];for(let H in O){let U=O[H];for(let N in U){let F=U[N];for(let L in F)h(F[L].object),delete F[L];delete U[N]}}delete i[C.id]}function p(C){for(let O in i){let H=i[O];for(let U in H){let N=H[U];if(N[C.id]===void 0)continue;let F=N[C.id];for(let L in F)h(F[L].object),delete F[L];delete N[C.id]}}}function y(C){for(let O in i){let H=i[O],U=C.isInstancedMesh===!0?C.id:0,N=H[U];if(N!==void 0){for(let F in N){let L=N[F];for(let q in L)h(L[q].object),delete L[q];delete N[F]}delete H[U],Object.keys(H).length===0&&delete i[O]}}}function E(){A(),o=!0,r!==s&&(r=s,c(r.object))}function A(){s.geometry=null,s.program=null,s.wireframe=!1}return{setup:a,reset:E,resetDefaultState:A,dispose:R,releaseStatesOfGeometry:T,releaseStatesOfObject:y,releaseStatesOfProgram:p,initAttributes:M,enableAttribute:m,disableUnusedAttributes:x}}function $_(n,t,e){let i;function s(l){i=l}function r(l,c){n.drawArrays(i,l,c),e.update(c,i,1)}function o(l,c,h){h!==0&&(n.drawArraysInstanced(i,l,c,h),e.update(c,i,h))}function a(l,c,h){if(h===0)return;t.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,l,0,c,0,h);let u=0;for(let f=0;f<h;f++)u+=c[f];e.update(u,i,1)}this.setMode=s,this.render=r,this.renderInstances=o,this.renderMultiDraw=a}function Z_(n,t,e,i){let s;function r(){if(s!==void 0)return s;if(t.has("EXT_texture_filter_anisotropic")===!0){let p=t.get("EXT_texture_filter_anisotropic");s=n.getParameter(p.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else s=0;return s}function o(p){return!(p!==Yn&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(p){let y=p===qn&&(t.has("EXT_color_buffer_half_float")||t.has("EXT_color_buffer_float"));return!(p!==_n&&p!==On&&!y&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE))}function l(p){if(p==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";p="mediump"}return p==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let c=e.precision!==void 0?e.precision:"highp",h=l(c);h!==c&&(ee("WebGLRenderer:",c,"not supported, using",h,"instead."),c=h);let d=e.reversedDepthBuffer===!0&&t.has("EXT_clip_control"),u=e.logarithmicDepthBuffer===!0&&d===!1;e.reversedDepthBuffer===!0&&d===!1&&ee("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer."),e.logarithmicDepthBuffer===!0&&d===!0&&ee("WebGLRenderer: Logarithmic depth buffer is ignored when reversed depth buffer is enabled.");let f=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),_=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),M=n.getParameter(n.MAX_TEXTURE_SIZE),m=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),g=n.getParameter(n.MAX_VERTEX_ATTRIBS),x=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),w=n.getParameter(n.MAX_VARYING_VECTORS),v=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),R=n.getParameter(n.MAX_SAMPLES),T=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:r,getMaxPrecision:l,textureFormatReadable:o,textureTypeReadable:a,precision:c,logarithmicDepthBuffer:u,reversedDepthBuffer:d,maxTextures:f,maxVertexTextures:_,maxTextureSize:M,maxCubemapSize:m,maxAttributes:g,maxVertexUniforms:x,maxVaryings:w,maxFragmentUniforms:v,maxSamples:R,samples:T}}function J_(n){let t=this,e=null,i=0,s=!1,r=!1,o=new bn,a=new ce,l={value:null,needsUpdate:!1};this.uniform=l,this.numPlanes=0,this.numIntersection=0,this.init=function(d,u){let f=d.length!==0||u||i!==0||s;return s=u,i=d.length,f},this.beginShadows=function(){r=!0,h(null)},this.endShadows=function(){r=!1},this.setGlobalState=function(d,u){e=h(d,u,0)},this.setState=function(d,u,f){let _=d.clippingPlanes,M=d.clipIntersection,m=d.clipShadows,g=n.get(d);if(!s||_===null||_.length===0||r&&!m)r?h(null):c();else{let x=r?0:i,w=x*4,v=g.clippingState||null;l.value=v,v=h(_,u,w,f);for(let R=0;R!==w;++R)v[R]=e[R];g.clippingState=v,this.numIntersection=M?this.numPlanes:0,this.numPlanes+=x}};function c(){l.value!==e&&(l.value=e,l.needsUpdate=i>0),t.numPlanes=i,t.numIntersection=0}function h(d,u,f,_){let M=d!==null?d.length:0,m=null;if(M!==0){if(m=l.value,_!==!0||m===null){let g=f+M*4,x=u.matrixWorldInverse;a.getNormalMatrix(x),(m===null||m.length<g)&&(m=new Float32Array(g));for(let w=0,v=f;w!==M;++w,v+=4)o.copy(d[w]).applyMatrix4(x,a),o.normal.toArray(m,v),m[v+3]=o.constant}l.value=m,l.needsUpdate=!0}return t.numPlanes=M,t.numIntersection=0,m}}var Uo=class extends wn{constructor(t=1,e={}){super(t,t,e),this.isWebGLCubeRenderTarget=!0;let i={width:t,height:t,depth:1},s=[i,i,i,i,i,i];this.texture=new jr(s),this._setTextureOptions(e),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(t,e){this.texture.type=e.type,this.texture.colorSpace=e.colorSpace,this.texture.generateMipmaps=e.generateMipmaps,this.texture.minFilter=e.minFilter,this.texture.magFilter=e.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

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
			`},s=new Wn(5,5,5),r=new Fn({name:"CubemapFromEquirect",uniforms:As(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:nn,blending:bs});r.uniforms.tEquirect.value=e;let o=new Se(s,r),a=e.minFilter;return e.minFilter===Ti&&(e.minFilter=dn),new hr(1,10,this).update(t,o),e.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(t,e=!0,i=!0,s=!0){let r=t.getRenderTarget();for(let o=0;o<6;o++)t.setRenderTarget(this,o),t.clear(e,i,s);t.setRenderTarget(r)}},vd=256,K_=3,Q_=20,Vd=256,Wd=16,j_=3,tx=new Y,ex=new fe,_r=class n{constructor(t){this._renderer=t,this._cubeSize=0,this._sourceTarget=null,this._cubeCamera=new hr(1,10,null),this._boxMesh=new Se(new Wn(5,5,5),null),this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null,this._integrationMaterial=null}fromScene(t,e=0,i=.1,s=100,r={}){let{size:o=256,position:a=tx}=r,l=this._renderer;this._setSize(o);let c=this._allocateTarget(),h=this._getSourceTarget(!0);e>0&&(h.texture.mipmapsAutoUpdate=!1);let d=l.autoClear,u=l.autoClearColor,f=l.autoClearDepth,_=l.autoClearStencil,M=t.background;l.autoClear=!0,l.autoClearColor=!0,l.autoClearDepth=!0,l.autoClearStencil=!0,M===null&&(t.background=l.getClearColor(ex));let m=new hr(i,s,h);return m.position.copy(a),m.update(l,t),l.autoClear=d,l.autoClearColor=u,l.autoClearDepth=f,l.autoClearStencil=_,t.background=M,e>0&&(h.texture.mipmapsAutoUpdate=!0,this._blur(c,e)),this._applyPMREM(c),c}fromEquirectangular(t,e=null){return this._fromTexture(t,e)}fromCubemap(t,e=null){return this._fromTexture(t,e)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=bd(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=Sd(),this._compileMaterial(this._equirectMaterial))}dispose(){this._sourceTarget!==null&&this._sourceTarget.dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._integrationMaterial!==null&&this._integrationMaterial.dispose(),this._boxMesh.geometry.dispose()}static lodToRoughness(t,e){return e>0?1-Math.sqrt(1-t/e):0}_setSize(t){this._cubeSize=Math.max(vd,ud(t))}_fromTexture(t,e){t.mapping===Ts||t.mapping===dr?this._setSize(t.image.length===0?vd:t.image[0].width||t.image[0].image.width):this._setSize(t.image.width/4);let i=e||this._allocateTarget();return this._textureToCubemap(t),this._applyPMREM(i),i}_allocateTarget(){let t=this._cubeSize,e=Md(t,!1,!1),i=Math.log2(t)-K_;for(let s=0;s<=i;s++)e.texture.mipmaps.push({width:t>>s,height:t>>s});return e.texture.name="PMREM",e.texture.isPMREMTexture=!0,e}_getSourceTarget(t=!1){let e=this._cubeSize,i=this._sourceTarget;return(i===null||i.width!==e||t&&i.depthBuffer===!1)&&(i!==null&&i.dispose(),this._sourceTarget=Md(e,!0,t)),this._sourceTarget}_compileMaterial(t){this._boxMesh.material=t,this._renderer.compile(this._boxMesh,this._cubeCamera.children[0])}_renderCube(t,e,i){let s=this._boxMesh,r=this._cubeCamera;s.material=i,r.renderTarget=t,r.activeMipmapLevel=e;let o=t.width>>e;t.viewport.set(0,0,o,o),r.update(this._renderer,s),t.viewport.set(0,0,t.width,t.height)}_textureToCubemap(t){let e;t.mapping===Ts||t.mapping===dr?(this._cubemapMaterial===null&&(this._cubemapMaterial=bd()),e=this._cubemapMaterial,e.uniforms.flipEnvMap.value=t.isRenderTargetTexture===!1?-1:1):(this._equirectMaterial===null&&(this._equirectMaterial=Sd()),e=this._equirectMaterial),e.uniforms.envMap.value=t,this._renderCube(this._getSourceTarget(),0,e)}_applyPMREM(t){this._ggxMaterial===null&&(this._ggxMaterial=nx(),this._integrationMaterial=ix());let e=this._cubeSize,i=t.texture.mipmaps.length-1,s=this._ggxMaterial.uniforms;s.envMap.value=this._sourceTarget.texture;let r=this._integrationMaterial.uniforms;r.envMap.value=this._sourceTarget.texture,r.sourceLod.value=Math.log2(e/Wd);for(let o=0;o<=i;o++){let a=n.lodToRoughness(o,i);if(o>i-j_)r.roughness.value=a,this._renderCube(t,o,this._integrationMaterial);else{let l=a>0?Math.log2(e)+.5*Math.log2(6/(Vd*Math.pow(a,4)))+.5:0;s.roughness.value=a,s.lodBias.value=l,this._renderCube(t,o,this._ggxMaterial)}}}_blur(t,e){this._blurMaterial===null&&(this._blurMaterial=sx());let i=this._blurMaterial,s=i.uniforms,r=this._sourceTarget;s.sigma.value=Math.min(e,Math.PI)/Math.SQRT2,s.envMap.value=r.texture,this._renderCube(t,0,i),s.envMap.value=t.texture,this._renderCube(r,0,i)}};function Md(n,t,e){return new Uo(n,{minFilter:Ti,generateMipmaps:t,type:qn,colorSpace:Vr,depthBuffer:e})}function Fo(n,t,e){return new Fn({name:n,uniforms:t,vertexShader:_e.cube_vert,fragmentShader:e,side:nn,blending:bs,depthTest:!1,depthWrite:!1})}function nx(){return Fo("PMREMGGXConvolution",{envMap:{value:null},roughness:{value:0},lodBias:{value:0}},`

		#define GGX_SAMPLES ${Vd}u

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
	`)}function ix(){return Fo("PMREMGGXIntegration",{envMap:{value:null},roughness:{value:0},sourceLod:{value:0},sourceSize:{value:Wd}},`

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
	`)}function sx(){return Fo("PMREMSphericalGaussianBlur",{envMap:{value:null},sigma:{value:0}},`

		#define SAMPLES ${Q_}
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
	`)}function Sd(){return Fo("PMREMEquirectangularToCubemap",{envMap:{value:null}},`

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
	`)}function bd(){return Fo("PMREMCubemapToCubemap",{envMap:{value:null},flipEnvMap:{value:-1}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float flipEnvMap;

		void main() {

			gl_FragColor = vec4( textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) ).rgb, 1.0 );

		}
	`)}function rx(n){let t=new WeakMap,e=new WeakMap,i=null;function s(u,f=!1){return u==null?null:f?o(u):r(u)}function r(u){if(u&&u.isTexture){let f=u.mapping;if(f===fl||f===dl)if(t.has(u)){let _=t.get(u).texture;return a(_,u.mapping)}else{let _=u.image;if(_&&_.height>0){let M=new Uo(_.height);return M.fromEquirectangularTexture(n,u),t.set(u,M),u.addEventListener("dispose",c),a(M.texture,u.mapping)}else return null}}return u}function o(u){if(u&&u.isTexture&&u.isPMREMTexture!==!0){let f=u.mapping,_=f===fl||f===dl,M=f===Ts||f===dr;if(_||M){let m=e.get(u),g=m!==void 0?m.texture.pmremVersion:0;if(u.isRenderTargetTexture&&u.pmremVersion!==g)return i===null&&(i=new _r(n)),m=_?i.fromEquirectangular(u,m):i.fromCubemap(u,m),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),m.texture;if(m!==void 0)return m.texture;{let x=u.image;return _&&x&&x.height>0||M&&x&&l(x)?(i===null&&(i=new _r(n)),m=_?i.fromEquirectangular(u):i.fromCubemap(u),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),u.addEventListener("dispose",h),m.texture):null}}}return u}function a(u,f){return f===fl?u.mapping=Ts:f===dl&&(u.mapping=dr),u}function l(u){let f=0,_=6;for(let M=0;M<_;M++)u[M]!==void 0&&f++;return f===_}function c(u){let f=u.target;f.removeEventListener("dispose",c);let _=t.get(f);_!==void 0&&(t.delete(f),_.dispose())}function h(u){let f=u.target;f.removeEventListener("dispose",h);let _=e.get(f);_!==void 0&&(e.delete(f),_.dispose())}function d(){t=new WeakMap,e=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:s,dispose:d}}function ox(n){let t={};function e(i){if(t[i]!==void 0)return t[i];let s=n.getExtension(i);return t[i]=s,s}return{has:function(i){return e(i)!==null},init:function(){e("EXT_color_buffer_float"),e("WEBGL_clip_cull_distance"),e("OES_texture_float_linear"),e("EXT_color_buffer_half_float"),e("WEBGL_multisampled_render_to_texture"),e("WEBGL_render_shared_exponent")},get:function(i){let s=e(i);return s===null&&ms("WebGLRenderer: "+i+" extension not supported."),s}}}function ax(n,t,e,i){let s={},r=new WeakMap,o=new FinalizationRegistry(_=>delete s[_]);function a(_){l(_.target)}function l(_){_.index!==null&&t.remove(_.index);for(let m in _.attributes)t.remove(_.attributes[m]);_.removeEventListener("dispose",a),delete s[_.id],o.unregister(_);let M=r.get(_);M&&(t.remove(M),r.delete(_)),i.releaseStatesOfGeometry(_),_.isInstancedBufferGeometry===!0&&delete _._maxInstanceCount,e.memory.geometries--}function c(_,M){return s[M.id]!==void 0||(M.addEventListener("dispose",a),s[M.id]=new WeakRef(M),o.register(M,M.id,M),e.memory.geometries++),M}function h(_){let M=_.attributes;for(let m in M)t.update(M[m],n.ARRAY_BUFFER)}function d(_){let M=_.index,m=_.attributes.position,g=0;if(m===void 0)return;let x=M!==null?M.array.length:m.array.length/3-1,w=m.count>=65535?$r:Yr,v=new w(Math.ceil(x/3)*6,1),R=v.array;if(M!==null){let p=M.array;g=M.version;for(let y=0,E=0;y<x;y+=3){let A=p[y+0],C=p[y+1],O=p[y+2];R[E++]=A,R[E++]=C,R[E++]=C,R[E++]=O,R[E++]=O,R[E++]=A}}else{g=m.version;for(let p=0,y=0;p<x;p+=3){let E=p+0,A=p+1,C=p+2;R[y++]=E,R[y++]=A,R[y++]=A,R[y++]=C,R[y++]=C,R[y++]=E}}v.version=g;let T=r.get(_);T&&t.remove(T),r.set(_,v)}function u(_){let M=r.get(_);if(M){let m=_.index;m!==null&&M.version<m.version&&d(_)}else d(_);return r.get(_)}function f(){for(let _ in s){let M=s[_].deref();M!==void 0&&l(M)}}return{get:c,update:h,getWireframeAttribute:u,dispose:f}}function lx(n,t,e){let i;function s(d){i=d}let r,o;function a(d){r=d.type,o=d.bytesPerElement}function l(d,u){n.drawElements(i,u,r,d*o),e.update(u,i,1)}function c(d,u,f){f!==0&&(n.drawElementsInstanced(i,u,r,d*o,f),e.update(u,i,f))}function h(d,u,f){if(f===0)return;t.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,u,0,r,d,0,f);let M=0;for(let m=0;m<f;m++)M+=u[m];e.update(M,i,1)}this.setMode=s,this.setIndex=a,this.render=l,this.renderInstances=c,this.renderMultiDraw=h}function cx(n){let t={geometries:0,textures:0},e={frame:0,calls:0,triangles:0,points:0,lines:0};function i(r,o,a){switch(e.calls++,o){case n.TRIANGLES:e.triangles+=a*(r/3);break;case n.LINES:e.lines+=a*(r/2);break;case n.LINE_STRIP:e.lines+=a*(r-1);break;case n.LINE_LOOP:e.lines+=a*r;break;case n.POINTS:e.points+=a*r;break;default:se("WebGLInfo: Unknown draw mode:",o);break}}function s(){e.calls=0,e.triangles=0,e.points=0,e.lines=0}return{memory:t,render:e,programs:null,autoReset:!0,reset:s,update:i}}function hx(n,t,e){let i=new WeakMap,s=new Fe;function r(o,a,l){let c=o.morphTargetInfluences,h=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,d=h!==void 0?h.length:0,u=i.get(a);if(u===void 0||u.count!==d){let E=function(){p.dispose(),i.delete(a),a.removeEventListener("dispose",E)};u!==void 0&&u.texture.dispose();let f=a.morphAttributes.position!==void 0,_=a.morphAttributes.normal!==void 0,M=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],g=a.morphAttributes.normal||[],x=a.morphAttributes.color||[],w=0;f===!0&&(w=1),_===!0&&(w=2),M===!0&&(w=3);let v=a.attributes.position.count*w,R=1;v>t.maxTextureSize&&(R=Math.ceil(v/t.maxTextureSize),v=t.maxTextureSize);let T=new Float32Array(v*R*4*d),p=new qr(T,v,R,d);p.type=On,p.needsUpdate=!0;let y=w*4;for(let A=0;A<d;A++){let C=m[A],O=g[A],H=x[A],U=v*R*4*A;for(let N=0;N<C.count;N++){let F=N*y;f===!0&&(s.fromBufferAttribute(C,N),T[U+F+0]=s.x,T[U+F+1]=s.y,T[U+F+2]=s.z,T[U+F+3]=0),_===!0&&(s.fromBufferAttribute(O,N),T[U+F+4]=s.x,T[U+F+5]=s.y,T[U+F+6]=s.z,T[U+F+7]=0),M===!0&&(s.fromBufferAttribute(H,N),T[U+F+8]=s.x,T[U+F+9]=s.y,T[U+F+10]=s.z,T[U+F+11]=H.itemSize===4?s.w:1)}}u={count:d,texture:p,size:new Mt(v,R)},i.set(a,u),a.addEventListener("dispose",E)}if(o.isInstancedMesh===!0&&o.morphTexture!==null)l.getUniforms().setValue(n,"morphTexture",o.morphTexture,e);else{let f=0;for(let M=0;M<c.length;M++)f+=c[M];let _=a.morphTargetsRelative?1:1-f;l.getUniforms().setValue(n,"morphTargetBaseInfluence",_),l.getUniforms().setValue(n,"morphTargetInfluences",c)}l.getUniforms().setValue(n,"morphTargetsTexture",u.texture,e),l.getUniforms().setValue(n,"morphTargetsTextureSize",u.size)}return{update:r}}function ux(n,t,e,i,s){let r=new WeakMap;function o(c){let h=s.render.frame,d=c.geometry,u=t.get(c,d);if(r.get(u)!==h&&(t.update(u),r.set(u,h)),c.isInstancedMesh&&(c.hasEventListener("dispose",l)===!1&&c.addEventListener("dispose",l),r.get(c)!==h&&(e.update(c.instanceMatrix,n.ARRAY_BUFFER),c.instanceColor!==null&&e.update(c.instanceColor,n.ARRAY_BUFFER),r.set(c,h))),c.isSkinnedMesh){let f=c.skeleton;r.get(f)!==h&&(f.update(),r.set(f,h))}return u}function a(){r=new WeakMap}function l(c){let h=c.target;h.removeEventListener("dispose",l),i.releaseStatesOfObject(h),e.remove(h.instanceMatrix),h.instanceColor!==null&&e.remove(h.instanceColor)}return{update:o,dispose:a}}var fx={[Ch]:"LINEAR_TONE_MAPPING",[Ph]:"REINHARD_TONE_MAPPING",[Ih]:"CINEON_TONE_MAPPING",[Lh]:"ACES_FILMIC_TONE_MAPPING",[Nh]:"AGX_TONE_MAPPING",[wo]:"NEUTRAL_TONE_MAPPING",[Dh]:"CUSTOM_TONE_MAPPING"};function dx(n,t,e,i,s,r){let o=new wn(t,e,{type:n,depthBuffer:s,stencilBuffer:r,samples:i?4:0,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,resolveDepthBuffer:!1,resolveStencilBuffer:!1}),a=null,l=null,c=null,h=new en;h.setAttribute("position",new Me([-1,3,0,-1,-1,0,3,-1,0],3)),h.setAttribute("uv",new Me([0,2,0,0,2,0],2));let d=new Ja({uniforms:{tDiffuse:{value:null}},vertexShader:`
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
			}`,depthTest:!1,depthWrite:!1}),u=new Se(h,d),f=new Ss(-1,1,1,-1,0,1),_=null,M=null,m=!1,g,x=null,w=[],v=!1;this.setSize=function(R,T){o.setSize(R,T),a!==null&&a.setSize(R,T),l!==null&&l.setSize(R,T);for(let p=0;p<w.length;p++){let y=w[p];y.setSize&&y.setSize(R,T)}},this.setEffects=function(R){w=R,v=w.length>0&&w[0].isRenderPass===!0;let T=o.width,p=o.height;w.length>0&&a===null&&(a=new wn(T,p,{type:qn,depthBuffer:!1,stencilBuffer:!1}),l=new wn(T,p,{type:qn,depthBuffer:!1,stencilBuffer:!1}));let y=s===!0&&w.some(E=>E.needsDepthTexture===!0);y!==(o.depthTexture!==null)&&(y===!0&&c===null&&(c=new Si(T,p),r===!0&&(c.format=Ei,c.type=Es)),o.dispose(),o.depthTexture=y?c:null,o.resolveDepthBuffer=y,o.storeMultisampledDepthBuffer=y);for(let E=0;E<w.length;E++){let A=w[E];A.setSize&&A.setSize(T,p),y&&A.needsDepthTexture===!0&&A.setDepthTexture&&A.setDepthTexture(c)}},this.begin=function(R,T){if(m||R.toneMapping===si&&w.length===0)return!1;if(x=T,T!==null){let p=T.width,y=T.height;(o.width!==p||o.height!==y)&&this.setSize(p,y)}return v===!1&&R.setRenderTarget(o),g=R.toneMapping,R.toneMapping=si,!0},this.hasRenderPass=function(){return v},this.end=function(R,T){R.toneMapping=g,m=!0;let p=o,y=a;for(let E=0;E<w.length;E++){let A=w[E];A.enabled!==!1&&(A.render(R,y,p,T),A.needsSwap!==!1&&(p=y,y=y===a?l:a))}if(_!==R.outputColorSpace||M!==R.toneMapping){_=R.outputColorSpace,M=R.toneMapping,d.defines={},ve.getTransfer(_)===Pe&&(d.defines.SRGB_TRANSFER="");let E=fx[M];E&&(d.defines[E]=""),d.needsUpdate=!0}d.uniforms.tDiffuse.value=p.texture,R.setRenderTarget(x),R.render(u,f),x=null,m=!1},this.isCompositing=function(){return m},this.dispose=function(){o.dispose(),a!==null&&a.dispose(),l!==null&&l.dispose(),h.dispose(),d.dispose()}}var Xd=new cn,qd=new Si(1,1),Yd=new to(1),$d=new qr,Zd=new Ga,Jd=new jr,wd=[],Td=[],Ed=new Float32Array(16),Ad=new Float32Array(9),Rd=new Float32Array(4);function xr(n,t,e){let i=n[0];if(i<=0||i>0)return n;let s=t*e,r=wd[s];if(r===void 0&&(r=new Float32Array(s),wd[s]=r),t!==0){i.toArray(r,0);for(let o=1,a=0;o!==t;++o)a+=e,n[o].toArray(r,a)}return r}function Ye(n,t){if(n.length!==t.length)return!1;for(let e=0,i=n.length;e<i;e++)if(n[e]!==t[e])return!1;return!0}function $e(n,t){for(let e=0,i=t.length;e<i;e++)n[e]=t[e]}function ec(n,t){let e=Td[t];e===void 0&&(e=new Int32Array(t),Td[t]=e);for(let i=0;i!==t;++i)e[i]=n.allocateTextureUnit();return e}function px(n,t){let e=this.cache;e[0]!==t&&(n.uniform1f(this.addr,t),e[0]=t)}function mx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2f(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ye(e,t))return;n.uniform2fv(this.addr,t),$e(e,t)}}function gx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3f(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else if(t.r!==void 0)(e[0]!==t.r||e[1]!==t.g||e[2]!==t.b)&&(n.uniform3f(this.addr,t.r,t.g,t.b),e[0]=t.r,e[1]=t.g,e[2]=t.b);else{if(Ye(e,t))return;n.uniform3fv(this.addr,t),$e(e,t)}}function _x(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4f(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ye(e,t))return;n.uniform4fv(this.addr,t),$e(e,t)}}function xx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ye(e,t))return;n.uniformMatrix2fv(this.addr,!1,t),$e(e,t)}else{if(Ye(e,i))return;Rd.set(i),n.uniformMatrix2fv(this.addr,!1,Rd),$e(e,i)}}function yx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ye(e,t))return;n.uniformMatrix3fv(this.addr,!1,t),$e(e,t)}else{if(Ye(e,i))return;Ad.set(i),n.uniformMatrix3fv(this.addr,!1,Ad),$e(e,i)}}function vx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(Ye(e,t))return;n.uniformMatrix4fv(this.addr,!1,t),$e(e,t)}else{if(Ye(e,i))return;Ed.set(i),n.uniformMatrix4fv(this.addr,!1,Ed),$e(e,i)}}function Mx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1i(this.addr,t),e[0]=t)}function Sx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2i(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ye(e,t))return;n.uniform2iv(this.addr,t),$e(e,t)}}function bx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3i(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(Ye(e,t))return;n.uniform3iv(this.addr,t),$e(e,t)}}function wx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4i(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ye(e,t))return;n.uniform4iv(this.addr,t),$e(e,t)}}function Tx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1ui(this.addr,t),e[0]=t)}function Ex(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2ui(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(Ye(e,t))return;n.uniform2uiv(this.addr,t),$e(e,t)}}function Ax(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3ui(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(Ye(e,t))return;n.uniform3uiv(this.addr,t),$e(e,t)}}function Rx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4ui(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(Ye(e,t))return;n.uniform4uiv(this.addr,t),$e(e,t)}}function nc(n){return n.version===0&&(n.compareFunction=Wh,n.needsUpdate=!0),n}function Cx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_2D_SHADOW?r=nc(qd):r=Xd,e.setTexture2D(t||r,s)}function Px(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture3D(t||Zd,s)}function Ix(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_CUBE_SHADOW?r=nc(Yd):r=Jd,e.setTextureCube(t||r,s)}function Lx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture2DArray(t||$d,s)}function Dx(n){switch(n){case 5126:return px;case 35664:return mx;case 35665:return gx;case 35666:return _x;case 35674:return xx;case 35675:return yx;case 35676:return vx;case 5124:case 35670:return Mx;case 35667:case 35671:return Sx;case 35668:case 35672:return bx;case 35669:case 35673:return wx;case 5125:return Tx;case 36294:return Ex;case 36295:return Ax;case 36296:return Rx;case 35678:case 36198:case 36298:case 36306:case 35682:return Cx;case 35679:case 36299:case 36307:return Px;case 35680:case 36300:case 36308:case 36293:return Ix;case 36289:case 36303:case 36311:case 36292:return Lx}}function Nx(n,t){n.uniform1fv(this.addr,t)}function Ux(n,t){let e=xr(t,this.size,2);n.uniform2fv(this.addr,e)}function Fx(n,t){let e=xr(t,this.size,3);n.uniform3fv(this.addr,e)}function Ox(n,t){let e=xr(t,this.size,4);n.uniform4fv(this.addr,e)}function Bx(n,t){let e=xr(t,this.size,4);n.uniformMatrix2fv(this.addr,!1,e)}function kx(n,t){let e=xr(t,this.size,9);n.uniformMatrix3fv(this.addr,!1,e)}function zx(n,t){let e=xr(t,this.size,16);n.uniformMatrix4fv(this.addr,!1,e)}function Hx(n,t){n.uniform1iv(this.addr,t)}function Gx(n,t){n.uniform2iv(this.addr,t)}function Vx(n,t){n.uniform3iv(this.addr,t)}function Wx(n,t){n.uniform4iv(this.addr,t)}function Xx(n,t){n.uniform1uiv(this.addr,t)}function qx(n,t){n.uniform2uiv(this.addr,t)}function Yx(n,t){n.uniform3uiv(this.addr,t)}function $x(n,t){n.uniform4uiv(this.addr,t)}function Zx(n,t,e){let i=this.cache,s=t.length,r=ec(e,s);Ye(i,r)||(n.uniform1iv(this.addr,r),$e(i,r));let o;this.type===n.SAMPLER_2D_SHADOW?o=nc(qd):o=Xd;for(let a=0;a!==s;++a)e.setTexture2D(t[a]||o,r[a])}function Jx(n,t,e){let i=this.cache,s=t.length,r=ec(e,s);Ye(i,r)||(n.uniform1iv(this.addr,r),$e(i,r));for(let o=0;o!==s;++o)e.setTexture3D(t[o]||Zd,r[o])}function Kx(n,t,e){let i=this.cache,s=t.length,r=ec(e,s);Ye(i,r)||(n.uniform1iv(this.addr,r),$e(i,r));let o;this.type===n.SAMPLER_CUBE_SHADOW?o=nc(Yd):o=Jd;for(let a=0;a!==s;++a)e.setTextureCube(t[a]||o,r[a])}function Qx(n,t,e){let i=this.cache,s=t.length,r=ec(e,s);Ye(i,r)||(n.uniform1iv(this.addr,r),$e(i,r));for(let o=0;o!==s;++o)e.setTexture2DArray(t[o]||$d,r[o])}function jx(n){switch(n){case 5126:return Nx;case 35664:return Ux;case 35665:return Fx;case 35666:return Ox;case 35674:return Bx;case 35675:return kx;case 35676:return zx;case 5124:case 35670:return Hx;case 35667:case 35671:return Gx;case 35668:case 35672:return Vx;case 35669:case 35673:return Wx;case 5125:return Xx;case 36294:return qx;case 36295:return Yx;case 36296:return $x;case 35678:case 36198:case 36298:case 36306:case 35682:return Zx;case 35679:case 36299:case 36307:return Jx;case 35680:case 36300:case 36308:case 36293:return Kx;case 36289:case 36303:case 36311:case 36292:return Qx}}var ou=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.setValue=Dx(e.type)}},au=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.size=e.size,this.setValue=jx(e.type)}},lu=class{constructor(t){this.id=t,this.seq=[],this.map={}}setValue(t,e,i){let s=this.seq;for(let r=0,o=s.length;r!==o;++r){let a=s[r];a.setValue(t,e[a.id],i)}}},su=/(\w+)(\])?(\[|\.)?/g;function Cd(n,t){n.seq.push(t),n.map[t.id]=t}function ty(n,t,e){let i=n.name,s=i.length;for(su.lastIndex=0;;){let r=su.exec(i),o=su.lastIndex,a=r[1],l=r[2]==="]",c=r[3];if(l&&(a=a|0),c===void 0||c==="["&&o+2===s){Cd(e,c===void 0?new ou(a,n,t):new au(a,n,t));break}else{let d=e.map[a];d===void 0&&(d=new lu(a),Cd(e,d)),e=d}}}var gr=class{constructor(t,e){this.seq=[],this.map={};let i=t.getProgramParameter(e,t.ACTIVE_UNIFORMS);for(let o=0;o<i;++o){let a=t.getActiveUniform(e,o),l=t.getUniformLocation(e,a.name);ty(a,l,this)}let s=[],r=[];for(let o of this.seq)o.type===t.SAMPLER_2D_SHADOW||o.type===t.SAMPLER_CUBE_SHADOW||o.type===t.SAMPLER_2D_ARRAY_SHADOW?s.push(o):r.push(o);s.length>0&&(this.seq=s.concat(r))}setValue(t,e,i,s){let r=this.map[e];r!==void 0&&r.setValue(t,i,s)}setOptional(t,e,i){let s=e[i];s!==void 0&&this.setValue(t,i,s)}static upload(t,e,i,s){for(let r=0,o=e.length;r!==o;++r){let a=e[r],l=i[a.id];l.needsUpdate!==!1&&a.setValue(t,l.value,s)}}static seqWithValue(t,e){let i=[];for(let s=0,r=t.length;s!==r;++s){let o=t[s];o.id in e&&i.push(o)}return i}};function Pd(n,t,e){let i=n.createShader(t);return n.shaderSource(i,e),n.compileShader(i),i}var ey=37297,ny=0;function iy(n,t){let e=n.split(`
`),i=[],s=Math.max(t-6,0),r=Math.min(t+6,e.length);for(let o=s;o<r;o++){let a=o+1;i.push(`${a===t?">":" "} ${a}: ${e[o]}`)}return i.join(`
`)}var Id=new ce;function sy(n){ve._getMatrix(Id,ve.workingColorSpace,n);let t=`mat3( ${Id.elements.map(e=>e.toFixed(4))} )`;switch(ve.getTransfer(n)){case Wr:return[t,"LinearTransferOETF"];case Pe:return[t,"sRGBTransferOETF"];default:return ee("WebGLProgram: Unsupported color space: ",n),[t,"LinearTransferOETF"]}}function Ld(n,t,e){let i=n.getShaderParameter(t,n.COMPILE_STATUS),r=(n.getShaderInfoLog(t)||"").trim();if(i&&r==="")return"";let o=/ERROR: 0:(\d+)/.exec(r);if(o){let a=parseInt(o[1]);return e.toUpperCase()+`

`+r+`

`+iy(n.getShaderSource(t),a)}else return r}function ry(n,t){let e=sy(t);return[`vec4 ${n}( vec4 value ) {`,`	return ${e[1]}( vec4( ${e[0]} * value.rgb, value.a ) );`,"}"].join(`
`)}var oy={[Ch]:"Linear",[Ph]:"Reinhard",[Ih]:"Cineon",[Lh]:"ACESFilmic",[Nh]:"AgX",[wo]:"Neutral",[Dh]:"Custom"};function ay(n,t){let e=oy[t];return e===void 0?(ee("WebGLProgram: Unsupported toneMapping:",t),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+e+"ToneMapping( color ); }"}var jl=new Y;function ly(){ve.getLuminanceCoefficients(jl);let n=jl.x.toFixed(4),t=jl.y.toFixed(4),e=jl.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${t}, ${e} );`,"	return dot( weights, rgb );","}"].join(`
`)}function cy(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(No).join(`
`)}function hy(n){let t=[];for(let e in n){let i=n[e];i!==!1&&t.push("#define "+e+" "+i)}return t.join(`
`)}function uy(n,t){let e={},i=n.getProgramParameter(t,n.ACTIVE_ATTRIBUTES);for(let s=0;s<i;s++){let r=n.getActiveAttrib(t,s),o=r.name,a=1;r.type===n.FLOAT_MAT2&&(a=2),r.type===n.FLOAT_MAT3&&(a=3),r.type===n.FLOAT_MAT4&&(a=4),e[o]={type:r.type,location:n.getAttribLocation(t,o),locationSize:a}}return e}function No(n){return n!==""}function Dd(n,t){let e=t.numSpotLightShadows+t.numSpotLightMaps-t.numSpotLightShadowsWithMaps;return n.replace(/NUM_SUN_LIGHTS/g,t.numSunLights).replace(/NUM_DIR_LIGHTS/g,t.numDirLights).replace(/NUM_SPOT_LIGHTS/g,t.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,t.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,e).replace(/NUM_RECT_AREA_LIGHTS/g,t.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,t.numPointLights).replace(/NUM_HEMI_LIGHTS/g,t.numHemiLights).replace(/NUM_SUN_LIGHT_SHADOWS/g,t.numSunLightShadows).replace(/NUM_DIR_LIGHT_SHADOWS/g,t.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,t.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,t.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,t.numPointLightShadows).replace(/NUM_LIGHT_PROBE_GRIDS/g,t.numLightProbeGrids)}function Nd(n,t){return n.replace(/NUM_CLIPPING_PLANES/g,t.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,t.numClippingPlanes-t.numClipIntersection)}var fy=/^[ \t]*#include +<([\w\d./]+)>/gm;function cu(n){return n.replace(fy,dy)}function dy(n,t){let e=_e[t];if(e===void 0)throw new Error("THREE.WebGLProgram: Can not resolve #include <"+t+">");return cu(e)}var py=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function Ud(n){return n.replace(py,my)}function my(n,t,e,i){let s="";for(let r=parseInt(t);r<parseInt(e);r++)s+=i.replace(/\[\s*i\s*\]/g,"[ "+r+" ]").replace(/UNROLLED_LOOP_INDEX/g,r);return s}function Fd(n){let t=`precision ${n.precision} float;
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
#define LOW_PRECISION`),t}var gy={[bo]:"SHADOWMAP_TYPE_PCF",[ur]:"SHADOWMAP_TYPE_VSM"};function _y(n){return gy[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var xy={[dr]:"ENVMAP_MODE_REFRACTION"};function yy(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":xy[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var vy={[ul]:"ENVMAP_BLENDING_MULTIPLY",[Zf]:"ENVMAP_BLENDING_MIX",[Jf]:"ENVMAP_BLENDING_ADD"};function My(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":vy[n.combine]||"ENVMAP_BLENDING_NONE"}function Sy(n,t,e,i){let s=n.getContext(),r=e.defines,o=e.vertexShader,a=e.fragmentShader,l=_y(e),c=e.envMapPMREM===!0?"ENVMAP_TYPE_PMREM":"ENVMAP_TYPE_CUBE",h=yy(e),d=My(e),u=cy(e),f=hy(r),_=s.createProgram(),M,m,g=e.glslVersion?"#version "+e.glslVersion+`
`:"";e.isRawShaderMaterial?(M=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f].filter(No).join(`
`),M.length>0&&(M+=`
`),m=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f].filter(No).join(`
`),m.length>0&&(m+=`
`)):(M=[Fd(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f,e.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",e.batching?"#define USE_BATCHING":"",e.batchingColor?"#define USE_BATCHING_COLOR":"",e.instancing?"#define USE_INSTANCING":"",e.instancingColor?"#define USE_INSTANCING_COLOR":"",e.instancingMorph?"#define USE_INSTANCING_MORPH":"",e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.map?"#define USE_MAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+h:"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.displacementMap?"#define USE_DISPLACEMENTMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.mapUv?"#define MAP_UV "+e.mapUv:"",e.alphaMapUv?"#define ALPHAMAP_UV "+e.alphaMapUv:"",e.lightMapUv?"#define LIGHTMAP_UV "+e.lightMapUv:"",e.aoMapUv?"#define AOMAP_UV "+e.aoMapUv:"",e.emissiveMapUv?"#define EMISSIVEMAP_UV "+e.emissiveMapUv:"",e.bumpMapUv?"#define BUMPMAP_UV "+e.bumpMapUv:"",e.normalMapUv?"#define NORMALMAP_UV "+e.normalMapUv:"",e.displacementMapUv?"#define DISPLACEMENTMAP_UV "+e.displacementMapUv:"",e.metalnessMapUv?"#define METALNESSMAP_UV "+e.metalnessMapUv:"",e.roughnessMapUv?"#define ROUGHNESSMAP_UV "+e.roughnessMapUv:"",e.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+e.anisotropyMapUv:"",e.clearcoatMapUv?"#define CLEARCOATMAP_UV "+e.clearcoatMapUv:"",e.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+e.clearcoatNormalMapUv:"",e.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+e.clearcoatRoughnessMapUv:"",e.diffuseRoughnessMapUv?"#define DIFFUSE_ROUGHNESSMAP_UV "+e.diffuseRoughnessMapUv:"",e.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+e.iridescenceMapUv:"",e.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+e.iridescenceThicknessMapUv:"",e.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+e.sheenColorMapUv:"",e.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+e.sheenRoughnessMapUv:"",e.specularMapUv?"#define SPECULARMAP_UV "+e.specularMapUv:"",e.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+e.specularColorMapUv:"",e.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+e.specularIntensityMapUv:"",e.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+e.transmissionMapUv:"",e.thicknessMapUv?"#define THICKNESSMAP_UV "+e.thicknessMapUv:"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexNormals?"#define HAS_NORMAL":"",e.vertexColors?"#define USE_COLOR":"",e.vertexAlphas?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.flatShading?"#define FLAT_SHADED":"",e.skinning?"#define USE_SKINNING":"",e.morphTargets?"#define USE_MORPHTARGETS":"",e.morphNormals&&e.flatShading===!1?"#define USE_MORPHNORMALS":"",e.morphColors?"#define USE_MORPHCOLORS":"",e.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+e.morphTextureStride:"",e.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+e.morphTargetsCount:"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.sizeAttenuation?"#define USE_SIZEATTENUATION":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(No).join(`
`),m=[Fd(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f,e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",e.map?"#define USE_MAP":"",e.matcap?"#define USE_MATCAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+c:"",e.envMap?"#define "+h:"",e.envMap?"#define "+d:"",e.envMapPMREM?"#define ENVMAP_MAX_LOD "+e.envMapMaxLod+".0":"",e.envMapPMREM?"#define ENVMAP_SIZE "+e.envMapSize+".0":"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoat?"#define USE_CLEARCOAT":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughness?"#define USE_DIFFUSE_ROUGHNESS":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.dispersion?"#define USE_DISPERSION":"",e.retroreflection?"#define USE_RETROREFLECTION":"",e.iridescence?"#define USE_IRIDESCENCE":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaTest?"#define USE_ALPHATEST":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.sheen?"#define USE_SHEEN":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexColors||e.instancingColor?"#define USE_COLOR":"",e.vertexAlphas||e.batchingColor?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.gradientMap?"#define USE_GRADIENTMAP":"",e.flatShading?"#define FLAT_SHADED":"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",e.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",e.toneMapping!==si?"#define TONE_MAPPING":"",e.toneMapping!==si?_e.tonemapping_pars_fragment:"",e.toneMapping!==si?ay("toneMapping",e.toneMapping):"",e.dithering?"#define DITHERING":"",e.opaque?"#define OPAQUE":"",_e.colorspace_pars_fragment,ry("linearToOutputTexel",e.outputColorSpace),ly(),e.useDepthPacking?"#define DEPTH_PACKING "+e.depthPacking:"",`
`].filter(No).join(`
`)),o=cu(o),o=Dd(o,e),o=Nd(o,e),a=cu(a),a=Dd(a,e),a=Nd(a,e),o=Ud(o),a=Ud(a),e.isRawShaderMaterial!==!0&&(g=`#version 300 es
`,M=[u,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+M,m=["#define varying in",e.glslVersion===Xh?"":"layout(location = 0) out highp vec4 pc_fragColor;",e.glslVersion===Xh?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+m);let x=g+M+o,w=g+m+a,v=Pd(s,s.VERTEX_SHADER,x),R=Pd(s,s.FRAGMENT_SHADER,w);s.attachShader(_,v),s.attachShader(_,R),e.index0AttributeName!==void 0?s.bindAttribLocation(_,0,e.index0AttributeName):e.hasPositionAttribute===!0&&s.bindAttribLocation(_,0,"position"),s.linkProgram(_);function T(A){if(n.debug.checkShaderErrors){let C=s.getProgramInfoLog(_)||"",O=s.getShaderInfoLog(v)||"",H=s.getShaderInfoLog(R)||"",U=C.trim(),N=O.trim(),F=H.trim(),L=!0,q=!0;if(s.getProgramParameter(_,s.LINK_STATUS)===!1)if(L=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(s,_,v,R);else{let X=Ld(s,v,"vertex"),tt=Ld(s,R,"fragment");se("WebGLProgram: Shader Error "+s.getError()+" - VALIDATE_STATUS "+s.getProgramParameter(_,s.VALIDATE_STATUS)+`

Material Name: `+A.name+`
Material Type: `+A.type+`

Program Info Log: `+U+`
`+X+`
`+tt)}else U!==""?ee("WebGLProgram: Program Info Log:",U):(N===""||F==="")&&(q=!1);q&&(A.diagnostics={runnable:L,programLog:U,vertexShader:{log:N,prefix:M},fragmentShader:{log:F,prefix:m}})}s.deleteShader(v),s.deleteShader(R),p=new gr(s,_),y=uy(s,_)}let p;this.getUniforms=function(){return p===void 0&&T(this),p};let y;this.getAttributes=function(){return y===void 0&&T(this),y};let E=e.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return E===!1&&(E=s.getProgramParameter(_,ey)),E},this.destroy=function(){i.releaseStatesOfProgram(this),s.deleteProgram(_),this.program=void 0},this.type=e.shaderType,this.name=e.shaderName,this.id=ny++,this.cacheKey=t,this.usedTimes=1,this.program=_,this.vertexShader=v,this.fragmentShader=R,this}var by=0,hu=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(t,e,i){let s=this._getShaderCacheForMaterial(t);return s.has(e)===!1&&(s.add(e),e.usedTimes++),s.has(i)===!1&&(s.add(i),i.usedTimes++),this}remove(t){let e=this.materialCache.get(t);for(let i of e)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(t),this}getVertexShaderStage(t){return this._getShaderStage(t.vertexShader)}getFragmentShaderStage(t){return this._getShaderStage(t.fragmentShader)}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(t){let e=this.materialCache,i=e.get(t);return i===void 0&&(i=new Set,e.set(t,i)),i}_getShaderStage(t){let e=this.shaderCache,i=e.get(t);return i===void 0&&(i=new uu(t),e.set(t,i)),i}},uu=class{constructor(t){this.id=by++,this.code=t,this.usedTimes=0}};function wy(n){return n===Qi||n===Po||n===Io}function Ty(n,t,e,i,s,r){let o=new or,a=new hu,l=new Set,c=[],h=new Map,d=i.logarithmicDepthBuffer,u={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function f(p){return l.add(p),p===0?"uv":`uv${p}`}function _(p,y,E,A,C,O){let H=A.fog,U=C.geometry,N=p.isMeshStandardMaterial||p.isMeshLambertMaterial||p.isMeshPhongMaterial?A.environment:null,F=p.isMeshStandardMaterial||p.isMeshLambertMaterial&&!p.envMap||p.isMeshPhongMaterial&&!p.envMap,L=t.get(p.envMap||N,F),q=u[p.type],X=i.precision;p.precision!==null&&(X=i.getMaxPrecision(p.precision),X!==p.precision&&ee("WebGLProgram.getParameters:",p.precision,"not supported, using",X,"instead."));let tt=U.morphAttributes.position||U.morphAttributes.normal||U.morphAttributes.color,ht=tt!==void 0?tt.length:0,St=0;U.morphAttributes.position!==void 0&&(St=1),U.morphAttributes.normal!==void 0&&(St=2),U.morphAttributes.color!==void 0&&(St=3);let Ft,J,Pt,Dt;if(q){let I=oi[q];Ft=I.vertexShader,J=I.fragmentShader}else{Ft=p.vertexShader,J=p.fragmentShader;let I=a.getVertexShaderStage(p),$=a.getFragmentShaderStage(p);a.update(p,I,$),Pt=I.id,Dt=$.id}let Ht=n.getRenderTarget(),Rt=n.state.buffers.depth.getReversed(),Yt=C.isInstancedMesh===!0,ye=C.isBatchedMesh===!0,Jt=!!p.map,oe=!!p.matcap,pe=!!L,ut=pe&&L.isPMREMTexture===!0,_t=!!p.aoMap,mt=!!p.lightMap,Nt=!!p.bumpMap&&p.wireframe===!1,wt=!!p.normalMap,ne=!!p.displacementMap,Bt=!!p.emissiveMap,le=!!p.metalnessMap,Ot=!!p.roughnessMap,Kt=p.anisotropy>0,k=p.clearcoat>0,Le=p.diffuseRoughness>0,me=p.dispersion>0,be=p.retroreflectivity>0,It=p.iridescence>0,ge=p.sheen>0,qt=p.transmission>0,kt=Kt&&!!p.anisotropyMap,P=k&&!!p.clearcoatMap,S=k&&!!p.clearcoatNormalMap,K=k&&!!p.clearcoatRoughnessMap,pt=Le&&!!p.diffuseRoughnessMap,lt=It&&!!p.iridescenceMap,Et=It&&!!p.iridescenceThicknessMap,ft=ge&&!!p.sheenColorMap,rt=ge&&!!p.sheenRoughnessMap,V=!!p.specularMap,xt=!!p.specularColorMap,B=!!p.specularIntensityMap,ot=qt&&!!p.transmissionMap,st=qt&&!!p.thicknessMap,gt=!!p.gradientMap,vt=!!p.alphaMap,yt=p.alphaTest>0,Vt=!!p.alphaHash,$t=!!p.extensions,dt=si;p.toneMapped&&(Ht===null||Ht.isXRRenderTarget===!0)&&(dt=n.toneMapping);let Wt=ut?L.isCompressedCubeTexture?L.image[0].mipmaps:L.mipmaps:null,he={shaderID:q,shaderType:p.type,shaderName:p.name,vertexShader:Ft,fragmentShader:J,defines:p.defines,customVertexShaderID:Pt,customFragmentShaderID:Dt,isRawShaderMaterial:p.isRawShaderMaterial===!0,glslVersion:p.glslVersion,precision:X,batching:ye,batchingColor:ye&&C._colorsTexture!==null,instancing:Yt,instancingColor:Yt&&C.instanceColor!==null,instancingMorph:Yt&&C.morphTexture!==null,outputColorSpace:Ht===null?n.outputColorSpace:Ht.isXRRenderTarget===!0?Ht.texture.colorSpace:ve.workingColorSpace,alphaToCoverage:!!p.alphaToCoverage,map:Jt,matcap:oe,envMap:pe,envMapMode:pe&&L.mapping,envMapPMREM:ut,envMapMaxLod:ut?Wt.length-1:null,envMapSize:ut?Wt[0].width:null,aoMap:_t,lightMap:mt,bumpMap:Nt,normalMap:wt,displacementMap:ne,emissiveMap:Bt,normalMapObjectSpace:wt&&p.normalMapType===jf,normalMapTangentSpace:wt&&p.normalMapType===Lo,packedNormalMap:wt&&p.normalMapType===Lo&&wy(p.normalMap.format),metalnessMap:le,roughnessMap:Ot,anisotropy:Kt,anisotropyMap:kt,clearcoat:k,clearcoatMap:P,clearcoatNormalMap:S,clearcoatRoughnessMap:K,diffuseRoughness:Le,diffuseRoughnessMap:pt,dispersion:me,retroreflection:be,iridescence:It,iridescenceMap:lt,iridescenceThicknessMap:Et,sheen:ge,sheenColorMap:ft,sheenRoughnessMap:rt,specularMap:V,specularColorMap:xt,specularIntensityMap:B,transmission:qt,transmissionMap:ot,thicknessMap:st,gradientMap:gt,opaque:p.transparent===!1&&p.blending===fr&&p.alphaToCoverage===!1,alphaMap:vt,alphaTest:yt,alphaHash:Vt,combine:p.combine,mapUv:Jt&&f(p.map.channel),aoMapUv:_t&&f(p.aoMap.channel),lightMapUv:mt&&f(p.lightMap.channel),bumpMapUv:Nt&&f(p.bumpMap.channel),normalMapUv:wt&&f(p.normalMap.channel),displacementMapUv:ne&&f(p.displacementMap.channel),emissiveMapUv:Bt&&f(p.emissiveMap.channel),metalnessMapUv:le&&f(p.metalnessMap.channel),roughnessMapUv:Ot&&f(p.roughnessMap.channel),anisotropyMapUv:kt&&f(p.anisotropyMap.channel),clearcoatMapUv:P&&f(p.clearcoatMap.channel),clearcoatNormalMapUv:S&&f(p.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:K&&f(p.clearcoatRoughnessMap.channel),diffuseRoughnessMapUv:pt&&f(p.diffuseRoughnessMap.channel),iridescenceMapUv:lt&&f(p.iridescenceMap.channel),iridescenceThicknessMapUv:Et&&f(p.iridescenceThicknessMap.channel),sheenColorMapUv:ft&&f(p.sheenColorMap.channel),sheenRoughnessMapUv:rt&&f(p.sheenRoughnessMap.channel),specularMapUv:V&&f(p.specularMap.channel),specularColorMapUv:xt&&f(p.specularColorMap.channel),specularIntensityMapUv:B&&f(p.specularIntensityMap.channel),transmissionMapUv:ot&&f(p.transmissionMap.channel),thicknessMapUv:st&&f(p.thicknessMap.channel),alphaMapUv:vt&&f(p.alphaMap.channel),vertexTangents:!!U.attributes.tangent&&(wt||Kt),vertexNormals:!!U.attributes.normal,vertexColors:p.vertexColors,vertexAlphas:p.vertexColors===!0&&!!U.attributes.color&&U.attributes.color.itemSize===4,pointsUvs:C.isPoints===!0&&!!U.attributes.uv&&(Jt||vt),fog:!!H,useFog:p.fog===!0,fogExp2:!!H&&H.isFogExp2,flatShading:p.wireframe===!1&&(p.flatShading===!0||U.attributes.normal===void 0&&wt===!1&&(p.isMeshLambertMaterial||p.isMeshPhongMaterial||p.isMeshStandardMaterial||p.isMeshPhysicalMaterial)),sizeAttenuation:p.sizeAttenuation===!0,logarithmicDepthBuffer:d,reversedDepthBuffer:Rt,skinning:C.isSkinnedMesh===!0,hasPositionAttribute:U.attributes.position!==void 0,morphTargets:U.morphAttributes.position!==void 0,morphNormals:U.morphAttributes.normal!==void 0,morphColors:U.morphAttributes.color!==void 0,morphTargetsCount:ht,morphTextureStride:St,numSunLights:y.sun.length,numDirLights:y.directional.length,numPointLights:y.point.length,numSpotLights:y.spot.length,numSpotLightMaps:y.spotLightMap.length,numRectAreaLights:y.rectArea.length,numHemiLights:y.hemi.length,numSunLightShadows:y.sunShadowMap.length,numDirLightShadows:y.directionalShadowMap.length,numPointLightShadows:y.pointShadowMap.length,numSpotLightShadows:y.spotShadowMap.length,numSpotLightShadowsWithMaps:y.numSpotLightShadowsWithMaps,numLightProbes:y.numLightProbes,numLightProbeGrids:O.filter(I=>I.texture!==null).length,numClippingPlanes:r.numPlanes,numClipIntersection:r.numIntersection,dithering:p.dithering,shadowMapEnabled:n.shadowMap.enabled&&E.length>0,shadowMapType:n.shadowMap.type,toneMapping:dt,decodeVideoTexture:Jt&&p.map.isVideoTexture===!0&&ve.getTransfer(p.map.colorSpace)===Pe,decodeVideoTextureEmissive:Bt&&p.emissiveMap.isVideoTexture===!0&&ve.getTransfer(p.emissiveMap.colorSpace)===Pe,premultipliedAlpha:p.premultipliedAlpha,doubleSided:p.side===gn,flipSided:p.side===nn,useDepthPacking:p.depthPacking>=0,depthPacking:p.depthPacking||0,index0AttributeName:p.index0AttributeName,extensionClipCullDistance:$t&&p.extensions.clipCullDistance===!0&&e.has("WEBGL_clip_cull_distance"),extensionMultiDraw:($t&&p.extensions.multiDraw===!0||ye)&&e.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:e.has("KHR_parallel_shader_compile"),customProgramCacheKey:p.customProgramCacheKey()};return he.vertexUv1s=l.has(1),he.vertexUv2s=l.has(2),he.vertexUv3s=l.has(3),l.clear(),he}function M(p){let y=[];if(p.shaderID?y.push(p.shaderID):(y.push(p.customVertexShaderID),y.push(p.customFragmentShaderID)),p.defines!==void 0)for(let E in p.defines)y.push(E),y.push(p.defines[E]);return p.isRawShaderMaterial===!1&&(m(y,p),g(y,p),y.push(n.outputColorSpace)),y.push(p.customProgramCacheKey),y.join()}function m(p,y){p.push(y.precision),p.push(y.outputColorSpace),p.push(y.envMapMode),p.push(y.envMapPMREM),p.push(y.envMapMaxLod),p.push(y.envMapSize),p.push(y.mapUv),p.push(y.alphaMapUv),p.push(y.lightMapUv),p.push(y.aoMapUv),p.push(y.bumpMapUv),p.push(y.normalMapUv),p.push(y.displacementMapUv),p.push(y.emissiveMapUv),p.push(y.metalnessMapUv),p.push(y.roughnessMapUv),p.push(y.anisotropyMapUv),p.push(y.clearcoatMapUv),p.push(y.clearcoatNormalMapUv),p.push(y.clearcoatRoughnessMapUv),p.push(y.diffuseRoughnessMapUv),p.push(y.iridescenceMapUv),p.push(y.iridescenceThicknessMapUv),p.push(y.sheenColorMapUv),p.push(y.sheenRoughnessMapUv),p.push(y.specularMapUv),p.push(y.specularColorMapUv),p.push(y.specularIntensityMapUv),p.push(y.transmissionMapUv),p.push(y.thicknessMapUv),p.push(y.combine),p.push(y.fogExp2),p.push(y.sizeAttenuation),p.push(y.morphTargetsCount),p.push(y.numSunLights),p.push(y.numDirLights),p.push(y.numPointLights),p.push(y.numSpotLights),p.push(y.numSpotLightMaps),p.push(y.numHemiLights),p.push(y.numRectAreaLights),p.push(y.numSunLightShadows),p.push(y.numDirLightShadows),p.push(y.numPointLightShadows),p.push(y.numSpotLightShadows),p.push(y.numSpotLightShadowsWithMaps),p.push(y.numLightProbes),p.push(y.numLightProbeGrids),p.push(y.shadowMapType),p.push(y.toneMapping),p.push(y.numClippingPlanes),p.push(y.numClipIntersection),p.push(y.depthPacking)}function g(p,y){o.disableAll(),y.instancing&&o.enable(0),y.instancingColor&&o.enable(1),y.instancingMorph&&o.enable(2),y.matcap&&o.enable(3),y.envMap&&o.enable(4),y.normalMapObjectSpace&&o.enable(5),y.normalMapTangentSpace&&o.enable(6),y.clearcoat&&o.enable(7),y.iridescence&&o.enable(8),y.alphaTest&&o.enable(9),y.vertexColors&&o.enable(10),y.vertexAlphas&&o.enable(11),y.vertexUv1s&&o.enable(12),y.vertexUv2s&&o.enable(13),y.vertexUv3s&&o.enable(14),y.vertexTangents&&o.enable(15),y.anisotropy&&o.enable(16),y.alphaHash&&o.enable(17),y.batching&&o.enable(18),y.dispersion&&o.enable(19),y.retroreflection&&o.enable(24),y.diffuseRoughness&&o.enable(25),y.batchingColor&&o.enable(20),y.gradientMap&&o.enable(21),y.packedNormalMap&&o.enable(22),y.vertexNormals&&o.enable(23),p.push(o.mask),o.disableAll(),y.fog&&o.enable(0),y.useFog&&o.enable(1),y.flatShading&&o.enable(2),y.logarithmicDepthBuffer&&o.enable(3),y.reversedDepthBuffer&&o.enable(4),y.skinning&&o.enable(5),y.morphTargets&&o.enable(6),y.morphNormals&&o.enable(7),y.morphColors&&o.enable(8),y.premultipliedAlpha&&o.enable(9),y.shadowMapEnabled&&o.enable(10),y.doubleSided&&o.enable(11),y.flipSided&&o.enable(12),y.useDepthPacking&&o.enable(13),y.dithering&&o.enable(14),y.transmission&&o.enable(15),y.sheen&&o.enable(16),y.opaque&&o.enable(17),y.pointsUvs&&o.enable(18),y.decodeVideoTexture&&o.enable(19),y.decodeVideoTextureEmissive&&o.enable(20),y.alphaToCoverage&&o.enable(21),y.numLightProbeGrids>0&&o.enable(22),y.hasPositionAttribute&&o.enable(23),p.push(o.mask)}function x(p){let y=u[p.type],E;if(y){let A=oi[y];E=_d.clone(A.uniforms)}else E=p.uniforms;return E}function w(p,y){let E=h.get(y);return E!==void 0?++E.usedTimes:(E=new Sy(n,y,p,s),c.push(E),h.set(y,E)),E}function v(p){if(--p.usedTimes===0){let y=c.indexOf(p);c[y]=c[c.length-1],c.pop(),h.delete(p.cacheKey),p.destroy()}}function R(p){a.remove(p)}function T(){a.dispose()}return{getParameters:_,getProgramCacheKey:M,getUniforms:x,acquireProgram:w,releaseProgram:v,releaseShaderCache:R,programs:c,dispose:T}}function Ey(){let n=new WeakMap;function t(o){return n.has(o)}function e(o){let a=n.get(o);return a===void 0&&(a={},n.set(o,a)),a}function i(o){n.delete(o)}function s(o,a,l){n.get(o)[a]=l}function r(){n=new WeakMap}return{has:t,get:e,remove:i,update:s,dispose:r}}function Ay(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.material.id!==t.material.id?n.material.id-t.material.id:n.materialVariant!==t.materialVariant?n.materialVariant-t.materialVariant:n.z!==t.z?n.z-t.z:n.id-t.id}function Od(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.z!==t.z?t.z-n.z:n.id-t.id}function Bd(){let n=[],t=0,e=[],i=[],s=[];function r(){t=0,e.length=0,i.length=0,s.length=0}function o(u){let f=0;return u.isInstancedMesh&&(f+=2),u.isSkinnedMesh&&(f+=1),f}function a(u,f,_,M,m,g){let x=n[t];return x===void 0?(x={id:u.id,object:u,geometry:f,material:_,materialVariant:o(u),groupOrder:M,renderOrder:u.renderOrder,z:m,group:g},n[t]=x):(x.id=u.id,x.object=u,x.geometry=f,x.material=_,x.materialVariant=o(u),x.groupOrder=M,x.renderOrder=u.renderOrder,x.z=m,x.group=g),t++,x}function l(u,f,_,M,m,g,x){x.reversedDepth===!0&&(m=-m);let w=a(u,f,_,M,m,g);_.transmission>0?i.push(w):_.transparent===!0?s.push(w):e.push(w)}function c(u,f,_,M,m,g){let x=a(u,f,_,M,m,g);_.transmission>0?i.unshift(x):_.transparent===!0?s.unshift(x):e.unshift(x)}function h(u,f){e.length>1&&e.sort(u||Ay),i.length>1&&i.sort(f||Od),s.length>1&&s.sort(f||Od)}function d(){for(let u=t,f=n.length;u<f;u++){let _=n[u];if(_.id===null)break;_.id=null,_.object=null,_.geometry=null,_.material=null,_.group=null}}return{opaque:e,transmissive:i,transparent:s,init:r,push:l,unshift:c,finish:d,sort:h}}function Ry(){let n=new WeakMap;function t(i,s){let r=n.get(i),o;return r===void 0?(o=new Bd,n.set(i,[o])):s>=r.length?(o=new Bd,r.push(o)):o=r[s],o}function e(){n=new WeakMap}return{get:t,dispose:e}}function Cy(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={direction:new Y,color:new fe};break;case"SpotLight":e={position:new Y,direction:new Y,color:new fe,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":e={position:new Y,color:new fe,distance:0,decay:0};break;case"HemisphereLight":e={direction:new Y,skyColor:new fe,groundColor:new fe};break;case"RectAreaLight":e={color:new fe,position:new Y,halfWidth:new Y,halfHeight:new Y};break}return n[t.id]=e,e}}}function Py(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Mt};break;case"SpotLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Mt};break;case"PointLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new Mt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[t.id]=e,e}}}var Iy=0;function Ly(n,t){return(t.castShadow?2:0)-(n.castShadow?2:0)+(t.map?1:0)-(n.map?1:0)}function Dy(n){let t=new Cy,e=Py(),i={version:0,hash:{sunLength:-1,directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numSunShadows:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],sun:[],sunShadow:[],sunShadowMap:[],sunShadowMatrix:[],sunShadowCascade:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let c=0;c<9;c++)i.probe.push(new Y);let s=new Y,r=new Ie,o=new Ie;function a(c){let h=0,d=0,u=0;for(let O=0;O<9;O++)i.probe[O].set(0,0,0);let f=0,_=0,M=0,m=0,g=0,x=0,w=0,v=0,R=0,T=0,p=0,y=0,E=0,A=0;c.sort(Ly);for(let O=0,H=c.length;O<H;O++){let U=c[O],N=U.color,F=U.intensity,L=U.distance,q=null;if(U.shadow&&U.shadow.map&&(U.shadow.map.texture.format===Qi?q=U.shadow.map.texture:q=U.shadow.map.depthTexture||U.shadow.map.texture),U.isAmbientLight)h+=N.r*F,d+=N.g*F,u+=N.b*F;else if(U.isLightProbe){for(let X=0;X<9;X++)i.probe[X].addScaledVector(U.sh.coefficients[X],F);A++}else if(U.isSunLight){let X=t.get(U);if(X.color.copy(U.color).multiplyScalar(U.intensity),U.castShadow){let tt=U.shadow,ht=e.get(U);ht.shadowIntensity=tt.intensity,ht.shadowBias=tt.bias,ht.shadowNormalBias=tt.normalBias,ht.shadowRadius=tt.radius,ht.shadowMapSize.copy(tt.mapSize).multiply(tt.getFrameExtents()),i.sunShadow[_]=ht,i.sunShadowMap[_]=q;let St=tt.getViewportCount();for(let Ft=0;Ft<St;Ft++)i.sunShadowMatrix[M+Ft]=tt.getMatrix(Ft),i.sunShadowCascade[M+Ft]=tt._cascadeData[Ft];M+=St,_++}i.sun[f]=X,f++}else if(U.isDirectionalLight){let X=t.get(U);if(X.color.copy(U.color).multiplyScalar(U.intensity),U.castShadow){let tt=U.shadow,ht=e.get(U);ht.shadowIntensity=tt.intensity,ht.shadowBias=tt.bias,ht.shadowNormalBias=tt.normalBias,ht.shadowRadius=tt.radius,ht.shadowMapSize=tt.mapSize,i.directionalShadow[m]=ht,i.directionalShadowMap[m]=q,i.directionalShadowMatrix[m]=U.shadow.matrix,R++}i.directional[m]=X,m++}else if(U.isSpotLight){let X=t.get(U);X.position.setFromMatrixPosition(U.matrixWorld),X.color.copy(N).multiplyScalar(F),X.distance=L,X.coneCos=Math.cos(U.angle),X.penumbraCos=Math.cos(U.angle*(1-U.penumbra)),X.decay=U.decay,i.spot[x]=X;let tt=U.shadow;if(U.map&&(i.spotLightMap[y]=U.map,y++,tt.updateMatrices(U),U.castShadow&&E++),i.spotLightMatrix[x]=tt.matrix,U.castShadow){let ht=e.get(U);ht.shadowIntensity=tt.intensity,ht.shadowBias=tt.bias,ht.shadowNormalBias=tt.normalBias,ht.shadowRadius=tt.radius,ht.shadowMapSize=tt.mapSize,i.spotShadow[x]=ht,i.spotShadowMap[x]=q,p++}x++}else if(U.isRectAreaLight){let X=t.get(U);X.color.copy(N).multiplyScalar(F),X.halfWidth.set(U.width*.5,0,0),X.halfHeight.set(0,U.height*.5,0),i.rectArea[w]=X,w++}else if(U.isPointLight){let X=t.get(U);if(X.color.copy(U.color).multiplyScalar(U.intensity),X.distance=U.distance,X.decay=U.decay,U.castShadow){let tt=U.shadow,ht=e.get(U);ht.shadowIntensity=tt.intensity,ht.shadowBias=tt.bias,ht.shadowNormalBias=tt.normalBias,ht.shadowRadius=tt.radius,ht.shadowMapSize=tt.mapSize,ht.shadowCameraNear=tt.camera.near,ht.shadowCameraFar=tt.camera.far,i.pointShadow[g]=ht,i.pointShadowMap[g]=q,i.pointShadowMatrix[g]=U.shadow.matrix,T++}i.point[g]=X,g++}else if(U.isHemisphereLight){let X=t.get(U);X.skyColor.copy(U.color).multiplyScalar(F),X.groundColor.copy(U.groundColor).multiplyScalar(F),i.hemi[v]=X,v++}}w>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=Ut.LTC_FLOAT_1,i.rectAreaLTC2=Ut.LTC_FLOAT_2):(i.rectAreaLTC1=Ut.LTC_HALF_1,i.rectAreaLTC2=Ut.LTC_HALF_2)),i.ambient[0]=h,i.ambient[1]=d,i.ambient[2]=u;let C=i.hash;(C.sunLength!==f||C.directionalLength!==m||C.pointLength!==g||C.spotLength!==x||C.rectAreaLength!==w||C.hemiLength!==v||C.numSunShadows!==_||C.numDirectionalShadows!==R||C.numPointShadows!==T||C.numSpotShadows!==p||C.numSpotMaps!==y||C.numLightProbes!==A)&&(i.sun.length=f,i.directional.length=m,i.spot.length=x,i.rectArea.length=w,i.point.length=g,i.hemi.length=v,i.sunShadow.length=_,i.sunShadowMap.length=_,i.sunShadowMatrix.length=M,i.sunShadowCascade.length=M,i.directionalShadow.length=R,i.directionalShadowMap.length=R,i.directionalShadowMatrix.length=R,i.pointShadow.length=T,i.pointShadowMap.length=T,i.pointShadowMatrix.length=T,i.spotShadow.length=p,i.spotShadowMap.length=p,i.spotLightMatrix.length=p+y-E,i.spotLightMap.length=y,i.numSpotLightShadowsWithMaps=E,i.numLightProbes=A,C.sunLength=f,C.directionalLength=m,C.pointLength=g,C.spotLength=x,C.rectAreaLength=w,C.hemiLength=v,C.numSunShadows=_,C.numDirectionalShadows=R,C.numPointShadows=T,C.numSpotShadows=p,C.numSpotMaps=y,C.numLightProbes=A,i.version=Iy++)}function l(c,h){let d=0,u=0,f=0,_=0,M=0,m=0,g=h.matrixWorldInverse;for(let x=0,w=c.length;x<w;x++){let v=c[x];if(v.isSunLight){let R=i.sun[d];R.direction.setFromMatrixPosition(v.matrixWorld),R.direction.transformDirection(g),d++}else if(v.isDirectionalLight){let R=i.directional[u];R.direction.setFromMatrixPosition(v.matrixWorld),s.setFromMatrixPosition(v.target.matrixWorld),R.direction.sub(s),R.direction.transformDirection(g),u++}else if(v.isSpotLight){let R=i.spot[_];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),R.direction.setFromMatrixPosition(v.matrixWorld),s.setFromMatrixPosition(v.target.matrixWorld),R.direction.sub(s),R.direction.transformDirection(g),_++}else if(v.isRectAreaLight){let R=i.rectArea[M];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),o.identity(),r.copy(v.matrixWorld),r.premultiply(g),o.extractRotation(r),R.halfWidth.set(v.width*.5,0,0),R.halfHeight.set(0,v.height*.5,0),R.halfWidth.applyMatrix4(o),R.halfHeight.applyMatrix4(o),M++}else if(v.isPointLight){let R=i.point[f];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),f++}else if(v.isHemisphereLight){let R=i.hemi[m];R.direction.setFromMatrixPosition(v.matrixWorld),R.direction.transformDirection(g),m++}}}return{setup:a,setupView:l,state:i}}function kd(n){let t=new Dy(n),e=[],i=[],s=[];function r(d){h.camera=d,e.length=0,i.length=0,s.length=0}function o(d){d.isLightProbeGrid?s.push(d):e.push(d)}function a(d){i.push(d)}function l(){t.setup(e),s.sort((d,u)=>d.priority-u.priority||d.id-u.id)}function c(d){t.setupView(e,d)}let h={lightsArray:e,shadowsArray:i,lightProbeGridArray:s,camera:null,lights:t,transmissionRenderTarget:{},textureUnits:0};return{init:r,state:h,setupLights:l,setupLightsView:c,pushLight:o,pushShadow:a}}function Ny(n){let t=new WeakMap;function e(s,r=0){let o=t.get(s),a;return o===void 0?(a=new kd(n),t.set(s,[a])):r>=o.length?(a=new kd(n),o.push(a)):a=o[r],a}function i(){t=new WeakMap}return{get:e,dispose:i}}var Uy=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,Fy=`uniform sampler2D shadow_pass;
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
}`,Oy=[new Y(1,0,0),new Y(-1,0,0),new Y(0,1,0),new Y(0,-1,0),new Y(0,0,1),new Y(0,0,-1)],By=[new Y(0,-1,0),new Y(0,-1,0),new Y(0,0,1),new Y(0,0,-1),new Y(0,-1,0),new Y(0,-1,0)],zd=new Ie,Do=new Y,ru=new Y;function ky(n,t,e){let i=new Xi,s=new Mt,r=new Mt,o=new Fe,a=new Ka,l=new Qa,c={},h=e.maxTextureSize,d={[Ki]:nn,[nn]:Ki,[gn]:gn},u=new Fn({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new Mt},radius:{value:4}},vertexShader:Uy,fragmentShader:Fy}),f=u.clone();f.defines.HORIZONTAL_PASS=1;let _=new en;_.setAttribute("position",new Vn(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let M=new Se(_,u),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=bo;let g=this.type;this.render=function(T,p,y){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||T.length===0)return;this.type===Pf&&(ee("WebGLShadowMap: PCFSoftShadowMap has been removed. Using PCFShadowMap instead."),this.type=bo);let E=n.getRenderTarget(),A=n.getActiveCubeFace(),C=n.getActiveMipmapLevel(),O=n.state;O.setBlending(bs),O.buffers.depth.getReversed()===!0?O.buffers.color.setClear(0,0,0,0):O.buffers.color.setClear(1,1,1,1),O.buffers.depth.setTest(!0),O.setScissorTest(!1);let H=g!==this.type;H&&p.traverse(function(U){U.material&&(Array.isArray(U.material)?U.material.forEach(N=>N.needsUpdate=!0):U.material.needsUpdate=!0)});for(let U=0,N=T.length;U<N;U++){let F=T[U],L=F.shadow;if(L===void 0){ee("WebGLShadowMap:",F,"has no shadow.");continue}if(L.autoUpdate===!1&&L.needsUpdate===!1)continue;s.copy(L.mapSize);let q=L.getFrameExtents();s.multiply(q),r.copy(L.mapSize),(s.x>h||s.y>h)&&(s.x>h&&(r.x=Math.floor(h/q.x),s.x=r.x*q.x,L.mapSize.x=r.x),s.y>h&&(r.y=Math.floor(h/q.y),s.y=r.y*q.y,L.mapSize.y=r.y));let X=n.state.buffers.depth.getReversed();if(L.camera._reversedDepth=X,L.map===null||H===!0){if(L.map!==null&&(L.map.depthTexture!==null&&(L.map.depthTexture.dispose(),L.map.depthTexture=null),L.map.dispose()),this.type===ur){if(F.isPointLight){ee("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}L.map=new wn(s.x,s.y,{format:Qi,type:qn,minFilter:dn,magFilter:dn,generateMipmaps:!1}),L.map.texture.name=F.name+".shadowMap",L.map.depthTexture=new Si(s.x,s.y,On),L.map.depthTexture.name=F.name+".shadowMapDepth",L.map.depthTexture.format=yi,L.map.depthTexture.compareFunction=null,L.map.depthTexture.minFilter=ze,L.map.depthTexture.magFilter=ze}else F.isPointLight?(L.map=new Uo(s.x),L.map.depthTexture=new to(s.x,Xn)):(L.map=new wn(s.x,s.y),L.map.depthTexture=new Si(s.x,s.y,Xn)),L.map.depthTexture.name=F.name+".shadowMap",L.map.depthTexture.format=yi,this.type===bo?(L.map.depthTexture.compareFunction=X?Vh:Gh,L.map.depthTexture.minFilter=dn,L.map.depthTexture.magFilter=dn):(L.map.depthTexture.compareFunction=null,L.map.depthTexture.minFilter=ze,L.map.depthTexture.magFilter=ze);L.camera.updateProjectionMatrix()}L.map.isWebGLCubeRenderTarget!==!0&&(L.map.width!==s.x||L.map.height!==s.y)&&L.map.setSize(s.x,s.y);let tt=L.map.isWebGLCubeRenderTarget?6:L.getViewportCount();F.isPointLight!==!0&&L.updateMatrices(F,y);let ht=(L.camera.layers.mask&4294967294)!==0?L.camera.layers:y.layers;for(let St=0;St<tt;St++){let Ft=L.getCamera(St);if(F.isPointLight){let J=L.camera,Pt=L.matrix,Dt=F.distance||J.far;Dt!==J.far&&(J.far=Dt,J.updateProjectionMatrix()),Do.setFromMatrixPosition(F.matrixWorld),J.position.copy(Do),ru.copy(J.position),ru.add(Oy[St]),J.up.copy(By[St]),J.lookAt(ru),J.updateMatrixWorld(),Pt.makeTranslation(-Do.x,-Do.y,-Do.z),zd.multiplyMatrices(J.projectionMatrix,J.matrixWorldInverse),L._frustum.setFromProjectionMatrix(zd,J.coordinateSystem,J.reversedDepth)}if(L.map.isWebGLCubeRenderTarget)n.setRenderTarget(L.map,St),n.clear();else{St===0&&(n.setRenderTarget(L.map),n.clear());let J=L.getViewport(St);o.set(r.x*J.x,r.y*J.y,r.x*J.z,r.y*J.w),O.viewport(o)}i=L.getFrustum(St),v(p,y,Ft,F,ht,this.type)}L.isPointLightShadow!==!0&&this.type===ur&&x(L,y),L.needsUpdate=!1}g=this.type,m.needsUpdate=!1,n.setRenderTarget(E,A,C)};function x(T,p){let y=t.update(M);u.defines.VSM_SAMPLES!==T.blurSamples&&(u.defines.VSM_SAMPLES=T.blurSamples,f.defines.VSM_SAMPLES=T.blurSamples,u.needsUpdate=!0,f.needsUpdate=!0),T.mapPass===null?T.mapPass=new wn(s.x,s.y,{format:Qi,type:qn}):(T.mapPass.width!==T.map.width||T.mapPass.height!==T.map.height)&&T.mapPass.setSize(T.map.width,T.map.height),u.uniforms.shadow_pass.value=T.map.depthTexture,u.uniforms.resolution.value.set(T.map.width,T.map.height),u.uniforms.radius.value=T.radius,n.setRenderTarget(T.mapPass),n.clear(),n.renderBufferDirect(p,null,y,u,M,null),f.uniforms.shadow_pass.value=T.mapPass.texture,f.uniforms.resolution.value.set(T.map.width,T.map.height),f.uniforms.radius.value=T.radius,n.setRenderTarget(T.map),n.clear(),n.renderBufferDirect(p,null,y,f,M,null)}function w(T,p,y,E){let A=null,C=y.isPointLight===!0?T.customDistanceMaterial:T.customDepthMaterial;if(C!==void 0)A=C;else if(A=y.isPointLight===!0?l:a,n.localClippingEnabled&&p.clipShadows===!0&&Array.isArray(p.clippingPlanes)&&p.clippingPlanes.length!==0||p.displacementMap&&p.displacementScale!==0||p.alphaMap&&p.alphaTest>0||p.map&&p.alphaTest>0||p.alphaToCoverage===!0){let O=A.uuid,H=p.uuid,U=c[O];U===void 0&&(U={},c[O]=U);let N=U[H];N===void 0&&(N=A.clone(),U[H]=N,p.addEventListener("dispose",R)),A=N}if(A.visible=p.visible,A.wireframe=p.wireframe,E===ur?A.side=p.shadowSide!==null?p.shadowSide:p.side:A.side=p.shadowSide!==null?p.shadowSide:d[p.side],A.alphaMap=p.alphaMap,A.alphaTest=p.alphaToCoverage===!0?.5:p.alphaTest,A.map=p.map,A.clipShadows=p.clipShadows,A.clippingPlanes=p.clippingPlanes,A.clipIntersection=p.clipIntersection,A.displacementMap=p.displacementMap,A.displacementScale=p.displacementScale,A.displacementBias=p.displacementBias,A.wireframeLinewidth=p.wireframeLinewidth,A.linewidth=p.linewidth,y.isPointLight===!0&&A.isMeshDistanceMaterial===!0){let O=n.properties.get(A);O.light=y}return A}function v(T,p,y,E,A,C){if(T.visible===!1)return;if(T.layers.test(A)&&(T.isMesh||T.isLine||T.isPoints)&&(T.castShadow||T.receiveShadow&&C===ur)&&(!T.frustumCulled||T.intersectsFrustum(i))){T.modelViewMatrix.multiplyMatrices(y.matrixWorldInverse,T.matrixWorld);let U=t.update(T),N=T.material;if(Array.isArray(N)){let F=U.groups;for(let L=0,q=F.length;L<q;L++){let X=F[L],tt=N[X.materialIndex];if(tt&&tt.visible){let ht=w(T,tt,E,C);T.onBeforeShadow(n,T,p,y,U,ht,X),n.renderBufferDirect(y,null,U,ht,T,X),T.onAfterShadow(n,T,p,y,U,ht,X)}}}else if(N.visible){let F=w(T,N,E,C);T.onBeforeShadow(n,T,p,y,U,F,null),n.renderBufferDirect(y,null,U,F,T,null),T.onAfterShadow(n,T,p,y,U,F,null)}}let H=T.children;for(let U=0,N=H.length;U<N;U++)v(H[U],p,y,E,A,C)}function R(T){T.target.removeEventListener("dispose",R);for(let y in c){let E=c[y],A=T.target.uuid;A in E&&(E[A].dispose(),delete E[A])}}}function zy(n,t){function e(){let B=!1,ot=new Fe,st=null,gt=new Fe(0,0,0,0);return{setMask:function(vt){st!==vt&&!B&&(n.colorMask(vt,vt,vt,vt),st=vt)},setLocked:function(vt){B=vt},setClear:function(vt,yt,Vt,$t,dt){dt===!0&&(vt*=$t,yt*=$t,Vt*=$t),ot.set(vt,yt,Vt,$t),gt.equals(ot)===!1&&(n.clearColor(vt,yt,Vt,$t),gt.copy(ot))},reset:function(){B=!1,st=null,gt.set(-1,0,0,0)}}}function i(){let B=!1,ot=!1,st=null,gt=null,vt=null;return{setReversed:function(yt){if(ot!==yt){let Vt=t.get("EXT_clip_control");yt?Vt.clipControlEXT(Vt.LOWER_LEFT_EXT,Vt.ZERO_TO_ONE_EXT):Vt.clipControlEXT(Vt.LOWER_LEFT_EXT,Vt.NEGATIVE_ONE_TO_ONE_EXT),ot=yt;let $t=vt;vt=null,this.setClear($t)}},getReversed:function(){return ot},setTest:function(yt){yt?Rt(n.DEPTH_TEST):Yt(n.DEPTH_TEST)},setMask:function(yt){st!==yt&&!B&&(n.depthMask(yt),st=yt)},setFunc:function(yt){if(ot&&(yt=hd[yt]),gt!==yt){switch(yt){case Pa:n.depthFunc(n.NEVER);break;case Ia:n.depthFunc(n.ALWAYS);break;case La:n.depthFunc(n.LESS);break;case nr:n.depthFunc(n.LEQUAL);break;case Da:n.depthFunc(n.EQUAL);break;case Na:n.depthFunc(n.GEQUAL);break;case Ua:n.depthFunc(n.GREATER);break;case Fa:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}gt=yt}},setLocked:function(yt){B=yt},setClear:function(yt){vt!==yt&&(vt=yt,ot&&(yt=1-yt),n.clearDepth(yt))},reset:function(){B=!1,st=null,gt=null,vt=null,ot=!1}}}function s(){let B=!1,ot=null,st=null,gt=null,vt=null,yt=null,Vt=null,$t=null,dt=null;return{setTest:function(Wt){B||(Wt?Rt(n.STENCIL_TEST):Yt(n.STENCIL_TEST))},setMask:function(Wt){ot!==Wt&&!B&&(n.stencilMask(Wt),ot=Wt)},setFunc:function(Wt,he,I){(st!==Wt||gt!==he||vt!==I)&&(n.stencilFunc(Wt,he,I),st=Wt,gt=he,vt=I)},setOp:function(Wt,he,I){(yt!==Wt||Vt!==he||$t!==I)&&(n.stencilOp(Wt,he,I),yt=Wt,Vt=he,$t=I)},setLocked:function(Wt){B=Wt},setClear:function(Wt){dt!==Wt&&(n.clearStencil(Wt),dt=Wt)},reset:function(){B=!1,ot=null,st=null,gt=null,vt=null,yt=null,Vt=null,$t=null,dt=null}}}let r=new e,o=new i,a=new s,l={},c=new WeakMap,h={},d={},u={},f=new WeakMap,_=[],M=null,m=!1,g=null,x=null,w=null,v=null,R=null,T=null,p=null,y=new fe(0,0,0),E=0,A=!1,C=null,O=null,H=null,U=null,N=null,F=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),L=!1,q=0,X=n.getParameter(n.VERSION);X.indexOf("WebGL")!==-1?(q=parseFloat(/^WebGL (\d)/.exec(X)[1]),L=q>=1):X.indexOf("OpenGL ES")!==-1&&(q=parseFloat(/^OpenGL ES (\d)/.exec(X)[1]),L=q>=2);let tt=null,ht={},St=n.getParameter(n.SCISSOR_BOX),Ft=n.getParameter(n.VIEWPORT),J=new Fe().fromArray(St),Pt=new Fe().fromArray(Ft);function Dt(B,ot,st,gt){let vt=new Uint8Array(4),yt=n.createTexture();n.bindTexture(B,yt),n.texParameteri(B,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(B,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let Vt=0;Vt<st;Vt++)B===n.TEXTURE_3D||B===n.TEXTURE_2D_ARRAY?n.texImage3D(ot,0,n.RGBA,1,1,gt,0,n.RGBA,n.UNSIGNED_BYTE,vt):n.texImage2D(ot+Vt,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,vt);return yt}let Ht={};Ht[n.TEXTURE_2D]=Dt(n.TEXTURE_2D,n.TEXTURE_2D,1),Ht[n.TEXTURE_CUBE_MAP]=Dt(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),Ht[n.TEXTURE_2D_ARRAY]=Dt(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),Ht[n.TEXTURE_3D]=Dt(n.TEXTURE_3D,n.TEXTURE_3D,1,1),r.setClear(0,0,0,1),o.setClear(1),a.setClear(0),Rt(n.DEPTH_TEST),o.setFunc(nr),Nt(!1),wt(bh),Rt(n.CULL_FACE),_t(bs);function Rt(B){h[B]!==!0&&(n.enable(B),h[B]=!0)}function Yt(B){h[B]!==!1&&(n.disable(B),h[B]=!1)}function ye(B,ot){return u[B]!==ot?(n.bindFramebuffer(B,ot),u[B]=ot,B===n.DRAW_FRAMEBUFFER&&(u[n.FRAMEBUFFER]=ot),B===n.FRAMEBUFFER&&(u[n.DRAW_FRAMEBUFFER]=ot),!0):!1}function Jt(B,ot){let st=_,gt=!1;if(B){st=f.get(ot),st===void 0&&(st=[],f.set(ot,st));let vt=B.textures;if(st.length!==vt.length||st[0]!==n.COLOR_ATTACHMENT0){for(let yt=0,Vt=vt.length;yt<Vt;yt++)st[yt]=n.COLOR_ATTACHMENT0+yt;st.length=vt.length,gt=!0}}else st[0]!==n.BACK&&(st[0]=n.BACK,gt=!0);gt&&n.drawBuffers(st)}function oe(B){return M!==B?(n.useProgram(B),M=B,!0):!1}let pe={[ws]:n.FUNC_ADD,[Lf]:n.FUNC_SUBTRACT,[Df]:n.FUNC_REVERSE_SUBTRACT};pe[Nf]=n.MIN,pe[Uf]=n.MAX;let ut={[Ff]:n.ZERO,[Of]:n.ONE,[Bf]:n.SRC_COLOR,[Ah]:n.SRC_ALPHA,[Wf]:n.SRC_ALPHA_SATURATE,[Gf]:n.DST_COLOR,[zf]:n.DST_ALPHA,[kf]:n.ONE_MINUS_SRC_COLOR,[Rh]:n.ONE_MINUS_SRC_ALPHA,[Vf]:n.ONE_MINUS_DST_COLOR,[Hf]:n.ONE_MINUS_DST_ALPHA,[Xf]:n.CONSTANT_COLOR,[qf]:n.ONE_MINUS_CONSTANT_COLOR,[Yf]:n.CONSTANT_ALPHA,[$f]:n.ONE_MINUS_CONSTANT_ALPHA};function _t(B,ot,st,gt,vt,yt,Vt,$t,dt,Wt){if(B===bs){m===!0&&(Yt(n.BLEND),m=!1);return}if(m===!1&&(Rt(n.BLEND),m=!0),B!==If){if(B!==g||Wt!==A){if((x!==ws||R!==ws)&&(n.blendEquation(n.FUNC_ADD),x=ws,R=ws),Wt)switch(B){case fr:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case wh:n.blendFunc(n.ONE,n.ONE);break;case Th:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Eh:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:se("WebGLState: Invalid blending: ",B);break}else switch(B){case fr:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case wh:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case Th:se("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case Eh:se("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:se("WebGLState: Invalid blending: ",B);break}w=null,v=null,T=null,p=null,y.set(0,0,0),E=0,g=B,A=Wt}return}vt=vt||ot,yt=yt||st,Vt=Vt||gt,(ot!==x||vt!==R)&&(n.blendEquationSeparate(pe[ot],pe[vt]),x=ot,R=vt),(st!==w||gt!==v||yt!==T||Vt!==p)&&(n.blendFuncSeparate(ut[st],ut[gt],ut[yt],ut[Vt]),w=st,v=gt,T=yt,p=Vt),($t.equals(y)===!1||dt!==E)&&(n.blendColor($t.r,$t.g,$t.b,dt),y.copy($t),E=dt),g=B,A=!1}function mt(B,ot){B.side===gn?Yt(n.CULL_FACE):Rt(n.CULL_FACE);let st=B.side===nn;ot&&(st=!st),Nt(st),B.blending===fr&&B.transparent===!1?_t(bs):_t(B.blending,B.blendEquation,B.blendSrc,B.blendDst,B.blendEquationAlpha,B.blendSrcAlpha,B.blendDstAlpha,B.blendColor,B.blendAlpha,B.premultipliedAlpha),o.setFunc(B.depthFunc),o.setTest(B.depthTest),o.setMask(B.depthWrite),r.setMask(B.colorWrite);let gt=B.stencilWrite;a.setTest(gt),gt&&(a.setMask(B.stencilWriteMask),a.setFunc(B.stencilFunc,B.stencilRef,B.stencilFuncMask),a.setOp(B.stencilFail,B.stencilZFail,B.stencilZPass)),Bt(B.polygonOffset,B.polygonOffsetFactor,B.polygonOffsetUnits),B.alphaToCoverage===!0?Rt(n.SAMPLE_ALPHA_TO_COVERAGE):Yt(n.SAMPLE_ALPHA_TO_COVERAGE)}function Nt(B){C!==B&&(B?n.frontFace(n.CW):n.frontFace(n.CCW),C=B)}function wt(B){B!==Rf?(Rt(n.CULL_FACE),B!==O&&(B===bh?n.cullFace(n.BACK):B===Cf?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):Yt(n.CULL_FACE),O=B}function ne(B){B!==H&&(L&&n.lineWidth(B),H=B)}function Bt(B,ot,st){B?(Rt(n.POLYGON_OFFSET_FILL),(U!==ot||N!==st)&&(U=ot,N=st,o.getReversed()&&(ot=-ot,st=-st),n.polygonOffset(ot,st))):Yt(n.POLYGON_OFFSET_FILL)}function le(B){B?Rt(n.SCISSOR_TEST):Yt(n.SCISSOR_TEST)}function Ot(B){B===void 0&&(B=n.TEXTURE0+F-1),tt!==B&&(n.activeTexture(B),tt=B)}function Kt(B,ot,st){st===void 0&&(tt===null?st=n.TEXTURE0+F-1:st=tt);let gt=ht[st];gt===void 0&&(gt={type:void 0,texture:void 0},ht[st]=gt),(gt.type!==B||gt.texture!==ot)&&(tt!==st&&(n.activeTexture(st),tt=st),n.bindTexture(B,ot||Ht[B]),gt.type=B,gt.texture=ot)}function k(){let B=ht[tt];B!==void 0&&B.type!==void 0&&(n.bindTexture(B.type,null),B.type=void 0,B.texture=void 0)}function Le(){try{n.compressedTexImage2D(...arguments)}catch(B){se("WebGLState:",B)}}function me(){try{n.compressedTexImage3D(...arguments)}catch(B){se("WebGLState:",B)}}function be(){try{n.texSubImage2D(...arguments)}catch(B){se("WebGLState:",B)}}function It(){try{n.texSubImage3D(...arguments)}catch(B){se("WebGLState:",B)}}function ge(){try{n.compressedTexSubImage2D(...arguments)}catch(B){se("WebGLState:",B)}}function qt(){try{n.compressedTexSubImage3D(...arguments)}catch(B){se("WebGLState:",B)}}function kt(){try{n.texStorage2D(...arguments)}catch(B){se("WebGLState:",B)}}function P(){try{n.texStorage3D(...arguments)}catch(B){se("WebGLState:",B)}}function S(){try{n.texImage2D(...arguments)}catch(B){se("WebGLState:",B)}}function K(){try{n.texImage3D(...arguments)}catch(B){se("WebGLState:",B)}}function pt(B){return d[B]!==void 0?d[B]:n.getParameter(B)}function lt(B,ot){d[B]!==ot&&(n.pixelStorei(B,ot),d[B]=ot)}function Et(B){J.equals(B)===!1&&(n.scissor(B.x,B.y,B.z,B.w),J.copy(B))}function ft(B){Pt.equals(B)===!1&&(n.viewport(B.x,B.y,B.z,B.w),Pt.copy(B))}function rt(B,ot){let st=c.get(ot);st===void 0&&(st=new WeakMap,c.set(ot,st));let gt=st.get(B);gt===void 0&&(gt=n.getUniformBlockIndex(ot,B.name),n.uniformBlockBinding(ot,gt,gt),st.set(B,gt))}function V(B,ot,st){let vt=c.get(ot).get(B);l[vt]!==st&&(n.bindBufferBase(n.UNIFORM_BUFFER,vt,st),l[vt]=st)}function xt(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),o.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),h={},d={},tt=null,ht={},u={},l={},f=new WeakMap,_=[],M=null,m=!1,g=null,x=null,w=null,v=null,R=null,T=null,p=null,y=new fe(0,0,0),E=0,A=!1,C=null,O=null,H=null,U=null,N=null,J.set(0,0,n.canvas.width,n.canvas.height),Pt.set(0,0,n.canvas.width,n.canvas.height),r.reset(),o.reset(),a.reset()}return{buffers:{color:r,depth:o,stencil:a},enable:Rt,disable:Yt,bindFramebuffer:ye,drawBuffers:Jt,useProgram:oe,setBlending:_t,setMaterial:mt,setFlipSided:Nt,setCullFace:wt,setLineWidth:ne,setPolygonOffset:Bt,setScissorTest:le,activeTexture:Ot,bindTexture:Kt,unbindTexture:k,compressedTexImage2D:Le,compressedTexImage3D:me,texImage2D:S,texImage3D:K,pixelStorei:lt,getParameter:pt,updateUBOMapping:rt,uniformBlockBinding:V,texStorage2D:kt,texStorage3D:P,texSubImage2D:be,texSubImage3D:It,compressedTexSubImage2D:ge,compressedTexSubImage3D:qt,scissor:Et,viewport:ft,reset:xt}}function Hy(n,t,e,i,s,r,o){let a=t.has("WEBGL_multisampled_render_to_texture")?t.get("WEBGL_multisampled_render_to_texture"):null,l=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),c=new Mt,h=new WeakMap,d=new Set,u,f=new WeakMap,_=new Set,M=new FinalizationRegistry(P=>_.delete(P)),m=!1;try{m=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function g(P,S){return m?new OffscreenCanvas(P,S):Xr("canvas")}function x(P,S,K){let pt=1,lt=kt(P);if((lt.width>K||lt.height>K)&&(pt=K/Math.max(lt.width,lt.height)),pt<1)if(typeof HTMLImageElement<"u"&&P instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&P instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&P instanceof ImageBitmap||typeof VideoFrame<"u"&&P instanceof VideoFrame){let Et=Math.floor(pt*lt.width),ft=Math.floor(pt*lt.height);u===void 0&&(u=g(Et,ft));let rt=S?g(Et,ft):u;return rt.width=Et,rt.height=ft,rt.getContext("2d").drawImage(P,0,0,Et,ft),ee("WebGLRenderer: Texture has been resized from ("+lt.width+"x"+lt.height+") to ("+Et+"x"+ft+")."),rt}else return"data"in P&&ee("WebGLRenderer: Image in DataTexture is too big ("+lt.width+"x"+lt.height+")."),P;return P}function w(P){return P.generateMipmaps}function v(P){n.generateMipmap(P)}function R(P){return P.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:P.isWebGL3DRenderTarget?n.TEXTURE_3D:P.isWebGLArrayRenderTarget||P.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function T(P,S,K,pt,lt,Et=!1){if(P!==null){if(n[P]!==void 0)return n[P];ee("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+P+"'")}let ft;pt&&(ft=t.get("EXT_texture_norm16"),ft||ee("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let rt=S;if(S===n.RED&&(K===n.FLOAT&&(rt=n.R32F),K===n.HALF_FLOAT&&(rt=n.R16F),K===n.UNSIGNED_BYTE&&(rt=n.R8),K===n.UNSIGNED_SHORT&&ft&&(rt=ft.R16_EXT),K===n.SHORT&&ft&&(rt=ft.R16_SNORM_EXT)),S===n.RED_INTEGER&&(K===n.UNSIGNED_BYTE&&(rt=n.R8UI),K===n.UNSIGNED_SHORT&&(rt=n.R16UI),K===n.UNSIGNED_INT&&(rt=n.R32UI),K===n.BYTE&&(rt=n.R8I),K===n.SHORT&&(rt=n.R16I),K===n.INT&&(rt=n.R32I)),S===n.RG&&(K===n.FLOAT&&(rt=n.RG32F),K===n.HALF_FLOAT&&(rt=n.RG16F),K===n.UNSIGNED_BYTE&&(rt=n.RG8),K===n.UNSIGNED_SHORT&&ft&&(rt=ft.RG16_EXT),K===n.SHORT&&ft&&(rt=ft.RG16_SNORM_EXT)),S===n.RG_INTEGER&&(K===n.UNSIGNED_BYTE&&(rt=n.RG8UI),K===n.UNSIGNED_SHORT&&(rt=n.RG16UI),K===n.UNSIGNED_INT&&(rt=n.RG32UI),K===n.BYTE&&(rt=n.RG8I),K===n.SHORT&&(rt=n.RG16I),K===n.INT&&(rt=n.RG32I)),S===n.RGB_INTEGER&&(K===n.UNSIGNED_BYTE&&(rt=n.RGB8UI),K===n.UNSIGNED_SHORT&&(rt=n.RGB16UI),K===n.UNSIGNED_INT&&(rt=n.RGB32UI),K===n.BYTE&&(rt=n.RGB8I),K===n.SHORT&&(rt=n.RGB16I),K===n.INT&&(rt=n.RGB32I)),S===n.RGBA_INTEGER&&(K===n.UNSIGNED_BYTE&&(rt=n.RGBA8UI),K===n.UNSIGNED_SHORT&&(rt=n.RGBA16UI),K===n.UNSIGNED_INT&&(rt=n.RGBA32UI),K===n.BYTE&&(rt=n.RGBA8I),K===n.SHORT&&(rt=n.RGBA16I),K===n.INT&&(rt=n.RGBA32I)),S===n.RGB&&(K===n.UNSIGNED_SHORT&&ft&&(rt=ft.RGB16_EXT),K===n.SHORT&&ft&&(rt=ft.RGB16_SNORM_EXT),K===n.UNSIGNED_INT_5_9_9_9_REV&&(rt=n.RGB9_E5),K===n.UNSIGNED_INT_10F_11F_11F_REV&&(rt=n.R11F_G11F_B10F)),S===n.RGBA){let V=Et?Wr:ve.getTransfer(lt);K===n.FLOAT&&(rt=n.RGBA32F),K===n.HALF_FLOAT&&(rt=n.RGBA16F),K===n.UNSIGNED_BYTE&&(rt=V===Pe?n.SRGB8_ALPHA8:n.RGBA8),K===n.UNSIGNED_SHORT&&ft&&(rt=ft.RGBA16_EXT),K===n.SHORT&&ft&&(rt=ft.RGBA16_SNORM_EXT),K===n.UNSIGNED_SHORT_4_4_4_4&&(rt=n.RGBA4),K===n.UNSIGNED_SHORT_5_5_5_1&&(rt=n.RGB5_A1)}return(rt===n.R16F||rt===n.R32F||rt===n.RG16F||rt===n.RG32F||rt===n.RGBA16F||rt===n.RGBA32F)&&t.get("EXT_color_buffer_float"),rt}function p(P,S){let K;return P?S===null||S===Xn||S===Es?K=n.DEPTH24_STENCIL8:S===On?K=n.DEPTH32F_STENCIL8:S===pr&&(K=n.DEPTH24_STENCIL8,ee("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):S===null||S===Xn||S===Es?K=n.DEPTH_COMPONENT24:S===On?K=n.DEPTH_COMPONENT32F:S===pr&&(K=n.DEPTH_COMPONENT16),K}function y(P,S){return w(P)===!0||P.isFramebufferTexture&&P.minFilter!==ze&&P.minFilter!==dn?Math.log2(Math.max(S.width,S.height))+1:P.mipmaps.length>0?P.mipmaps.length:P.isCompressedTexture&&Array.isArray(P.image)?S.mipmaps.length:1}function E(P){let S=new WeakRef(P);i.get(P).__ref=S,_.add(S),M.register(P,S,S)}function A(P){let S=i.get(P).__ref;S!==void 0&&(_.delete(S),M.unregister(S))}function C(P){H(P.target)}function O(P){U(P.target)}function H(P){P.removeEventListener("dispose",C),A(P),F(P),P.isVideoTexture&&h.delete(P),P.isHTMLTexture&&d.delete(P)}function U(P){P.removeEventListener("dispose",O),A(P),q(P)}function N(){for(let P of _){let S=P.deref();S!==void 0&&(S.isRenderTarget===!0?U(S):H(S))}_.clear(),d.clear()}function F(P){let S=i.get(P);if(S.__webglInit===void 0)return;let K=P.source,pt=f.get(K);if(pt){let lt=pt[S.__cacheKey];lt.usedTimes--,lt.usedTimes===0&&L(P),Object.keys(pt).length===0&&f.delete(K)}i.remove(P)}function L(P){let S=i.get(P);n.deleteTexture(S.__webglTexture);let K=P.source,pt=f.get(K);delete pt[S.__cacheKey],o.memory.textures--}function q(P){let S=i.get(P);S.__depthDisposeCallback&&S.__depthDisposeCallback();let K=P.depthTexture;if(K&&K.renderTarget===P&&H(K),P.isWebGLCubeRenderTarget)for(let lt=0;lt<6;lt++){if(Array.isArray(S.__webglFramebuffer[lt]))for(let Et=0;Et<S.__webglFramebuffer[lt].length;Et++)n.deleteFramebuffer(S.__webglFramebuffer[lt][Et]);else n.deleteFramebuffer(S.__webglFramebuffer[lt]);S.__webglDepthbuffer&&n.deleteRenderbuffer(S.__webglDepthbuffer[lt])}else{if(Array.isArray(S.__webglFramebuffer))for(let lt=0;lt<S.__webglFramebuffer.length;lt++)n.deleteFramebuffer(S.__webglFramebuffer[lt]);else n.deleteFramebuffer(S.__webglFramebuffer);if(S.__webglDepthbuffer&&n.deleteRenderbuffer(S.__webglDepthbuffer),S.__webglMultisampledFramebuffer&&n.deleteFramebuffer(S.__webglMultisampledFramebuffer),S.__webglColorRenderbuffer)for(let lt=0;lt<S.__webglColorRenderbuffer.length;lt++)S.__webglColorRenderbuffer[lt]&&n.deleteRenderbuffer(S.__webglColorRenderbuffer[lt]);S.__webglDepthRenderbuffer&&n.deleteRenderbuffer(S.__webglDepthRenderbuffer)}let pt=P.textures;for(let lt=0,Et=pt.length;lt<Et;lt++){let ft=i.get(pt[lt]);ft.__webglTexture&&(n.deleteTexture(ft.__webglTexture),o.memory.textures--),i.remove(pt[lt])}i.remove(P)}let X=0;function tt(){X=0}function ht(){return X}function St(P){X=P}function Ft(){let P=X;return P>=s.maxTextures&&ee("WebGLTextures: Trying to use "+(P+1)+" texture units while this GPU supports only "+s.maxTextures),X+=1,P}function J(P){let S=[];return S.push(P.wrapS),S.push(P.wrapT),S.push(P.wrapR||0),S.push(P.magFilter),S.push(P.minFilter),S.push(P.anisotropy),S.push(P.internalFormat),S.push(P.format),S.push(P.type),S.push(P.generateMipmaps),S.push(P.mipmapsAutoUpdate),S.push(P.premultiplyAlpha),S.push(P.flipY),S.push(P.unpackAlignment),S.push(P.colorSpace),S.join()}function Pt(P,S){let K=i.get(P);if(P.isVideoTexture&&ge(P),P.isRenderTargetTexture===!1&&P.isExternalTexture!==!0&&P.version>0&&K.__version!==P.version){let pt=P.image;if(pt===null)ee("WebGLRenderer: Texture marked for update but no image data found.");else if(pt.complete===!1)ee("WebGLRenderer: Texture marked for update but image is incomplete");else{mt(K,P,S);return}}else P.isExternalTexture&&(K.__webglTexture=P.sourceTexture?P.sourceTexture:null);e.bindTexture(n.TEXTURE_2D,K.__webglTexture,n.TEXTURE0+S)}function Dt(P,S){let K=i.get(P);if(P.isRenderTargetTexture===!1&&P.version>0&&K.__version!==P.version){mt(K,P,S);return}else P.isExternalTexture&&(K.__webglTexture=P.sourceTexture?P.sourceTexture:null);e.bindTexture(n.TEXTURE_2D_ARRAY,K.__webglTexture,n.TEXTURE0+S)}function Ht(P,S){let K=i.get(P);if(P.isRenderTargetTexture===!1&&P.version>0&&K.__version!==P.version){mt(K,P,S);return}e.bindTexture(n.TEXTURE_3D,K.__webglTexture,n.TEXTURE0+S)}function Rt(P,S){let K=i.get(P);if(P.version>0&&K.__version!==P.version){Nt(K,P,S);return}e.bindTexture(n.TEXTURE_CUBE_MAP,K.__webglTexture,n.TEXTURE0+S)}let Yt={[ir]:n.REPEAT,[jn]:n.CLAMP_TO_EDGE,[Oa]:n.MIRRORED_REPEAT},ye={[ze]:n.NEAREST,[Kf]:n.NEAREST_MIPMAP_NEAREST,[To]:n.NEAREST_MIPMAP_LINEAR,[dn]:n.LINEAR,[pl]:n.LINEAR_MIPMAP_NEAREST,[Ti]:n.LINEAR_MIPMAP_LINEAR},Jt={[ed]:n.NEVER,[Wh]:n.ALWAYS,[nd]:n.LESS,[Gh]:n.LEQUAL,[id]:n.EQUAL,[Vh]:n.GEQUAL,[sd]:n.GREATER,[rd]:n.NOTEQUAL};function oe(P,S){if(S.type===On&&t.has("OES_texture_float_linear")===!1&&(S.magFilter===dn||S.magFilter===pl||S.magFilter===To||S.magFilter===Ti||S.minFilter===dn||S.minFilter===pl||S.minFilter===To||S.minFilter===Ti)&&ee("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(P,n.TEXTURE_WRAP_S,Yt[S.wrapS]),n.texParameteri(P,n.TEXTURE_WRAP_T,Yt[S.wrapT]),(P===n.TEXTURE_3D||P===n.TEXTURE_2D_ARRAY)&&n.texParameteri(P,n.TEXTURE_WRAP_R,Yt[S.wrapR]),n.texParameteri(P,n.TEXTURE_MAG_FILTER,ye[S.magFilter]),n.texParameteri(P,n.TEXTURE_MIN_FILTER,ye[S.minFilter]),S.compareFunction&&(n.texParameteri(P,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(P,n.TEXTURE_COMPARE_FUNC,Jt[S.compareFunction])),t.has("EXT_texture_filter_anisotropic")===!0){if(S.magFilter===ze||S.minFilter!==To&&S.minFilter!==Ti||S.type===On&&t.has("OES_texture_float_linear")===!1)return;if(S.anisotropy>1||i.get(S).__currentAnisotropy){let K=t.get("EXT_texture_filter_anisotropic");n.texParameterf(P,K.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(S.anisotropy,s.getMaxAnisotropy())),i.get(S).__currentAnisotropy=S.anisotropy}}}function pe(P,S){let K=!1;P.__webglInit===void 0&&(P.__webglInit=!0,S.addEventListener("dispose",C),E(S));let pt=S.source,lt=f.get(pt);lt===void 0&&(lt={},f.set(pt,lt));let Et=J(S);if(Et!==P.__cacheKey){lt[Et]===void 0&&(lt[Et]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,K=!0),lt[Et].usedTimes++;let ft=lt[P.__cacheKey];ft!==void 0&&(lt[P.__cacheKey].usedTimes--,ft.usedTimes===0&&L(S)),P.__cacheKey=Et,P.__webglTexture=lt[Et].texture}return K}function ut(P,S,K){return Math.floor(Math.floor(P/K)/S)}function _t(P,S,K,pt){let Et=P.updateRanges;if(Et.length===0)e.texSubImage2D(n.TEXTURE_2D,0,0,0,S.width,S.height,K,pt,S.data);else{Et.sort((B,ot)=>B.start-ot.start);let ft=0;for(let B=1;B<Et.length;B++){let ot=Et[ft],st=Et[B],gt=ot.start+ot.count,vt=ut(st.start,S.width,4),yt=ut(ot.start,S.width,4);st.start<=gt+1&&vt===yt&&ut(st.start+st.count-1,S.width,4)===vt?ot.count=Math.max(ot.count,st.start+st.count-ot.start):(++ft,Et[ft]=st)}Et.length=ft+1;let rt=e.getParameter(n.UNPACK_ROW_LENGTH),V=e.getParameter(n.UNPACK_SKIP_PIXELS),xt=e.getParameter(n.UNPACK_SKIP_ROWS);e.pixelStorei(n.UNPACK_ROW_LENGTH,S.width);for(let B=0,ot=Et.length;B<ot;B++){let st=Et[B],gt=Math.floor(st.start/4),vt=Math.ceil(st.count/4),yt=gt%S.width,Vt=Math.floor(gt/S.width),$t=vt,dt=1;e.pixelStorei(n.UNPACK_SKIP_PIXELS,yt),e.pixelStorei(n.UNPACK_SKIP_ROWS,Vt),e.texSubImage2D(n.TEXTURE_2D,0,yt,Vt,$t,dt,K,pt,S.data)}P.clearUpdateRanges(),e.pixelStorei(n.UNPACK_ROW_LENGTH,rt),e.pixelStorei(n.UNPACK_SKIP_PIXELS,V),e.pixelStorei(n.UNPACK_SKIP_ROWS,xt)}}function mt(P,S,K){let pt=n.TEXTURE_2D;(S.isDataArrayTexture||S.isCompressedArrayTexture)&&(pt=n.TEXTURE_2D_ARRAY),S.isData3DTexture&&(pt=n.TEXTURE_3D);let lt=pe(P,S),Et=S.source;e.bindTexture(pt,P.__webglTexture,n.TEXTURE0+K);let ft=i.get(Et);if(Et.version!==ft.__version||lt===!0){if(e.activeTexture(n.TEXTURE0+K),(typeof ImageBitmap<"u"&&S.image instanceof ImageBitmap)===!1){let dt=ve.getPrimaries(ve.workingColorSpace),Wt=S.colorSpace===Ai?null:ve.getPrimaries(S.colorSpace),he=S.colorSpace===Ai||dt===Wt?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,S.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,S.premultiplyAlpha),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,he)}e.pixelStorei(n.UNPACK_ALIGNMENT,S.unpackAlignment);let V=x(S.image,!1,s.maxTextureSize);V=qt(S,V);let xt=r.convert(S.format,S.colorSpace),B=r.convert(S.type),ot=T(S.internalFormat,xt,B,S.normalized,S.colorSpace,S.isVideoTexture);oe(pt,S);let st,gt=S.mipmaps,vt=S.isVideoTexture!==!0,yt=ft.__version===void 0||lt===!0,Vt=Et.dataReady,$t=y(S,V);if(S.isDepthTexture)ot=p(S.format===Ei,S.type),yt&&(vt?e.texStorage2D(n.TEXTURE_2D,1,ot,V.width,V.height):e.texImage2D(n.TEXTURE_2D,0,ot,V.width,V.height,0,xt,B,null));else if(S.isDataTexture)if(gt.length>0){vt&&yt&&e.texStorage2D(n.TEXTURE_2D,$t,ot,gt[0].width,gt[0].height);for(let dt=0,Wt=gt.length;dt<Wt;dt++)st=gt[dt],vt?Vt&&e.texSubImage2D(n.TEXTURE_2D,dt,0,0,st.width,st.height,xt,B,st.data):e.texImage2D(n.TEXTURE_2D,dt,ot,st.width,st.height,0,xt,B,st.data);S.generateMipmaps=!1}else vt?(yt&&e.texStorage2D(n.TEXTURE_2D,$t,ot,V.width,V.height),Vt&&_t(S,V,xt,B)):e.texImage2D(n.TEXTURE_2D,0,ot,V.width,V.height,0,xt,B,V.data);else if(S.isCompressedTexture)if(S.isCompressedArrayTexture){vt&&yt&&e.texStorage3D(n.TEXTURE_2D_ARRAY,$t,ot,gt[0].width,gt[0].height,V.depth);for(let dt=0,Wt=gt.length;dt<Wt;dt++)if(st=gt[dt],S.format!==Yn)if(xt!==null)if(vt){if(Vt)if(S.layerUpdates.size>0){let he=Qh(st.width,st.height,S.format,S.type);for(let I of S.layerUpdates){let $=st.data.subarray(I*he/st.data.BYTES_PER_ELEMENT,(I+1)*he/st.data.BYTES_PER_ELEMENT);e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,dt,0,0,I,st.width,st.height,1,xt,$)}}else e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,dt,0,0,0,st.width,st.height,V.depth,xt,st.data)}else e.compressedTexImage3D(n.TEXTURE_2D_ARRAY,dt,ot,st.width,st.height,V.depth,0,st.data,0,0);else ee("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else vt?Vt&&e.texSubImage3D(n.TEXTURE_2D_ARRAY,dt,0,0,0,st.width,st.height,V.depth,xt,B,st.data):e.texImage3D(n.TEXTURE_2D_ARRAY,dt,ot,st.width,st.height,V.depth,0,xt,B,st.data);S.layerUpdates.size>0&&S.clearLayerUpdates()}else{vt&&yt&&e.texStorage2D(n.TEXTURE_2D,$t,ot,gt[0].width,gt[0].height);for(let dt=0,Wt=gt.length;dt<Wt;dt++)st=gt[dt],S.format!==Yn?xt!==null?vt?Vt&&e.compressedTexSubImage2D(n.TEXTURE_2D,dt,0,0,st.width,st.height,xt,st.data):e.compressedTexImage2D(n.TEXTURE_2D,dt,ot,st.width,st.height,0,st.data):ee("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):vt?Vt&&e.texSubImage2D(n.TEXTURE_2D,dt,0,0,st.width,st.height,xt,B,st.data):e.texImage2D(n.TEXTURE_2D,dt,ot,st.width,st.height,0,xt,B,st.data)}else if(S.isDataArrayTexture)if(vt){if(yt&&e.texStorage3D(n.TEXTURE_2D_ARRAY,$t,ot,V.width,V.height,V.depth),Vt)if(S.layerUpdates.size>0){let dt=Qh(V.width,V.height,S.format,S.type);for(let Wt of S.layerUpdates){let he=V.data.subarray(Wt*dt/V.data.BYTES_PER_ELEMENT,(Wt+1)*dt/V.data.BYTES_PER_ELEMENT);e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,Wt,V.width,V.height,1,xt,B,he)}S.clearLayerUpdates()}else e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,V.width,V.height,V.depth,xt,B,V.data)}else e.texImage3D(n.TEXTURE_2D_ARRAY,0,ot,V.width,V.height,V.depth,0,xt,B,V.data);else if(S.isData3DTexture)vt?(yt&&e.texStorage3D(n.TEXTURE_3D,$t,ot,V.width,V.height,V.depth),Vt&&e.texSubImage3D(n.TEXTURE_3D,0,0,0,0,V.width,V.height,V.depth,xt,B,V.data)):e.texImage3D(n.TEXTURE_3D,0,ot,V.width,V.height,V.depth,0,xt,B,V.data);else if(S.isFramebufferTexture){if(yt)if(vt)e.texStorage2D(n.TEXTURE_2D,$t,ot,V.width,V.height);else{let dt=V.width,Wt=V.height;for(let he=0;he<$t;he++)e.texImage2D(n.TEXTURE_2D,he,ot,dt,Wt,0,xt,B,null),dt>>=1,Wt>>=1}}else if(S.isHTMLTexture){if("texElementImage2D"in n){let dt=n.canvas;if(dt.hasAttribute("layoutsubtree")||dt.setAttribute("layoutsubtree","true"),V.parentNode!==dt){dt.appendChild(V),d.add(S),dt.onpaint=Wt=>{let he=Wt.changedElements;for(let I of d)he.includes(I.image)&&(I.needsUpdate=!0)},dt.requestPaint();return}if(n.texElementImage2D.length===3)n.texElementImage2D(n.TEXTURE_2D,n.RGBA8,V);else{let he=n.RGBA,I=n.RGBA,$=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,0,he,I,$,V)}n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(gt.length>0){if(vt&&yt){let dt=kt(gt[0]);e.texStorage2D(n.TEXTURE_2D,$t,ot,dt.width,dt.height)}for(let dt=0,Wt=gt.length;dt<Wt;dt++)st=gt[dt],vt?Vt&&e.texSubImage2D(n.TEXTURE_2D,dt,0,0,xt,B,st):e.texImage2D(n.TEXTURE_2D,dt,ot,xt,B,st);S.generateMipmaps=!1}else if(vt){if(yt){let dt=kt(V);e.texStorage2D(n.TEXTURE_2D,$t,ot,dt.width,dt.height)}Vt&&e.texSubImage2D(n.TEXTURE_2D,0,0,0,xt,B,V)}else e.texImage2D(n.TEXTURE_2D,0,ot,xt,B,V);w(S)&&S.mipmapsAutoUpdate===!0&&v(pt),ft.__version=Et.version,S.onUpdate&&S.onUpdate(S)}P.__version=S.version}function Nt(P,S,K){if(S.image.length!==6)return;let pt=pe(P,S),lt=S.source;e.bindTexture(n.TEXTURE_CUBE_MAP,P.__webglTexture,n.TEXTURE0+K);let Et=i.get(lt);if(lt.version!==Et.__version||pt===!0){e.activeTexture(n.TEXTURE0+K);let ft=ve.getPrimaries(ve.workingColorSpace),rt=S.colorSpace===Ai?null:ve.getPrimaries(S.colorSpace),V=S.colorSpace===Ai||ft===rt?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,S.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,S.premultiplyAlpha),e.pixelStorei(n.UNPACK_ALIGNMENT,S.unpackAlignment),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,V);let xt=S.isCompressedTexture||S.image[0].isCompressedTexture,B=S.image[0]&&S.image[0].isDataTexture,ot=[];for(let I=0;I<6;I++)!xt&&!B?ot[I]=x(S.image[I],!0,s.maxCubemapSize):ot[I]=B?S.image[I].image:S.image[I],ot[I]=qt(S,ot[I]);let st=ot[0],gt=r.convert(S.format,S.colorSpace),vt=r.convert(S.type),yt=T(S.internalFormat,gt,vt,S.normalized,S.colorSpace),Vt=S.isVideoTexture!==!0,$t=Et.__version===void 0||pt===!0,dt=lt.dataReady,Wt=y(S,st);oe(n.TEXTURE_CUBE_MAP,S);let he;if(S.isDepthTexture){if(yt=p(S.format===Ei,S.type),$t)if(Vt)e.texStorage2D(n.TEXTURE_CUBE_MAP,1,yt,st.width,st.height);else for(let I=0;I<6;I++)e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,0,yt,st.width,st.height,0,gt,vt,null)}else if(xt){Vt&&$t&&e.texStorage2D(n.TEXTURE_CUBE_MAP,Wt,yt,st.width,st.height);for(let I=0;I<6;I++){he=ot[I].mipmaps;for(let $=0;$<he.length;$++){let at=he[$];S.format!==Yn?gt!==null?Vt?dt&&e.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$,0,0,at.width,at.height,gt,at.data):e.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$,yt,at.width,at.height,0,at.data):ee("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):Vt?dt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$,0,0,at.width,at.height,gt,vt,at.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$,yt,at.width,at.height,0,gt,vt,at.data)}}}else{if(he=S.mipmaps,Vt&&$t){he.length>0&&Wt++;let I=kt(ot[0]);e.texStorage2D(n.TEXTURE_CUBE_MAP,Wt,yt,I.width,I.height)}for(let I=0;I<6;I++)if(B){Vt?dt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,0,0,0,ot[I].width,ot[I].height,gt,vt,ot[I].data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,0,yt,ot[I].width,ot[I].height,0,gt,vt,ot[I].data);for(let $=0;$<he.length;$++){let bt=he[$].image[I].image;Vt?dt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$+1,0,0,bt.width,bt.height,gt,vt,bt.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$+1,yt,bt.width,bt.height,0,gt,vt,bt.data)}}else{Vt?dt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,0,0,0,gt,vt,ot[I]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,0,yt,gt,vt,ot[I]);for(let $=0;$<he.length;$++){let at=he[$];Vt?dt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$+1,0,0,gt,vt,at.image[I]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+I,$+1,yt,gt,vt,at.image[I])}}}w(S)&&S.mipmapsAutoUpdate===!0&&v(n.TEXTURE_CUBE_MAP),Et.__version=lt.version,S.onUpdate&&S.onUpdate(S)}P.__version=S.version}function wt(P,S,K,pt,lt,Et){let ft=r.convert(K.format,K.colorSpace),rt=r.convert(K.type),V=T(K.internalFormat,ft,rt,K.normalized,K.colorSpace),xt=i.get(S),B=i.get(K);if(B.__renderTarget=S,!xt.__hasExternalTextures){let ot=Math.max(1,S.width>>Et),st=Math.max(1,S.height>>Et);lt===n.TEXTURE_3D||lt===n.TEXTURE_2D_ARRAY?e.texImage3D(lt,Et,V,ot,st,S.depth,0,ft,rt,null):e.texImage2D(lt,Et,V,ot,st,0,ft,rt,null)}e.bindFramebuffer(n.FRAMEBUFFER,P),It(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pt,lt,B.__webglTexture,0,be(S)):(lt===n.TEXTURE_2D||lt>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&lt<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,pt,lt,B.__webglTexture,Et),e.bindFramebuffer(n.FRAMEBUFFER,null)}function ne(P,S,K){if(n.bindRenderbuffer(n.RENDERBUFFER,P),S.depthBuffer){let pt=S.depthTexture,lt=pt&&pt.isDepthTexture?pt.type:null,Et=p(S.stencilBuffer,lt),ft=S.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;It(S)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,be(S),Et,S.width,S.height):K?n.renderbufferStorageMultisample(n.RENDERBUFFER,be(S),Et,S.width,S.height):n.renderbufferStorage(n.RENDERBUFFER,Et,S.width,S.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,ft,n.RENDERBUFFER,P)}else{let pt=S.textures;for(let lt=0;lt<pt.length;lt++){let Et=pt[lt],ft=r.convert(Et.format,Et.colorSpace),rt=r.convert(Et.type),V=T(Et.internalFormat,ft,rt,Et.normalized,Et.colorSpace);It(S)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,be(S),V,S.width,S.height):K?n.renderbufferStorageMultisample(n.RENDERBUFFER,be(S),V,S.width,S.height):n.renderbufferStorage(n.RENDERBUFFER,V,S.width,S.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function Bt(P,S,K){let pt=S.isWebGLCubeRenderTarget===!0;if(e.bindFramebuffer(n.FRAMEBUFFER,P),!(S.depthTexture&&S.depthTexture.isDepthTexture))throw new Error("THREE.WebGLTextures: renderTarget.depthTexture must be an instance of THREE.DepthTexture.");let lt=i.get(S.depthTexture);lt.__renderTarget=S;let Et=pt?S.depthTexture.image[0]:S.depthTexture.image;(!lt.__webglTexture||Et.width!==S.width||Et.height!==S.height)&&(Et.width=S.width,Et.height=S.height,S.depthTexture.needsUpdate=!0),pt?Rt(S.depthTexture,0):Pt(S.depthTexture,0);let ft=lt.__webglTexture,rt=be(S),V=pt?n.TEXTURE_CUBE_MAP_POSITIVE_X+K:n.TEXTURE_2D,xt=S.depthTexture.format===Ei?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(S.depthTexture.format===yi)It(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,xt,V,ft,0,rt):n.framebufferTexture2D(n.FRAMEBUFFER,xt,V,ft,0);else if(S.depthTexture.format===Ei)It(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,xt,V,ft,0,rt):n.framebufferTexture2D(n.FRAMEBUFFER,xt,V,ft,0);else throw new Error("THREE.WebGLTextures: Unknown depthTexture format.")}function le(P){let S=i.get(P),K=P.isWebGLCubeRenderTarget===!0;if(S.__boundDepthTexture!==P.depthTexture){let pt=P.depthTexture;if(S.__depthDisposeCallback&&S.__depthDisposeCallback(),pt){let lt=()=>{delete S.__boundDepthTexture,delete S.__depthDisposeCallback,pt.removeEventListener("dispose",lt)};pt.addEventListener("dispose",lt),S.__depthDisposeCallback=lt}S.__boundDepthTexture=pt}if(P.depthTexture&&!S.__autoAllocateDepthBuffer)if(K)for(let pt=0;pt<6;pt++)Bt(S.__webglFramebuffer[pt],P,pt);else P.texture.mipmaps.length>0?Bt(S.__webglFramebuffer[0],P,0):Bt(S.__webglFramebuffer,P,0);else if(K){S.__webglDepthbuffer=[];for(let pt=0;pt<6;pt++)if(e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer[pt]),S.__webglDepthbuffer[pt]===void 0)S.__webglDepthbuffer[pt]=n.createRenderbuffer(),ne(S.__webglDepthbuffer[pt],P,!1);else{let lt=P.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Et=S.__webglDepthbuffer[pt];n.bindRenderbuffer(n.RENDERBUFFER,Et),n.framebufferRenderbuffer(n.FRAMEBUFFER,lt,n.RENDERBUFFER,Et)}}else if(P.texture.mipmaps.length>0?e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer[0]):e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer),S.__webglDepthbuffer===void 0)S.__webglDepthbuffer=n.createRenderbuffer(),ne(S.__webglDepthbuffer,P,!1);else{let lt=P.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Et=S.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,Et),n.framebufferRenderbuffer(n.FRAMEBUFFER,lt,n.RENDERBUFFER,Et)}e.bindFramebuffer(n.FRAMEBUFFER,null)}function Ot(P,S,K){let pt=i.get(P);S!==void 0&&wt(pt.__webglFramebuffer,P,P.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),K!==void 0&&le(P)}function Kt(P){let S=P.texture,K=i.get(P),pt=i.get(S);P.addEventListener("dispose",O),E(P);let lt=P.textures,Et=P.isWebGLCubeRenderTarget===!0,ft=lt.length>1;if(ft||(pt.__webglTexture===void 0&&(pt.__webglTexture=n.createTexture()),pt.__version=S.version,o.memory.textures++),Et){K.__webglFramebuffer=[];for(let rt=0;rt<6;rt++)if(S.mipmaps.length>0){K.__webglFramebuffer[rt]=[];for(let V=0;V<S.mipmaps.length;V++)K.__webglFramebuffer[rt][V]=n.createFramebuffer()}else K.__webglFramebuffer[rt]=n.createFramebuffer()}else{if(S.mipmaps.length>0){K.__webglFramebuffer=[];for(let rt=0;rt<S.mipmaps.length;rt++)K.__webglFramebuffer[rt]=n.createFramebuffer()}else K.__webglFramebuffer=n.createFramebuffer();if(ft)for(let rt=0,V=lt.length;rt<V;rt++){let xt=i.get(lt[rt]);xt.__webglTexture===void 0&&(xt.__webglTexture=n.createTexture(),o.memory.textures++)}if(P.samples>0&&It(P)===!1){K.__webglMultisampledFramebuffer=n.createFramebuffer(),K.__webglColorRenderbuffer=[],e.bindFramebuffer(n.FRAMEBUFFER,K.__webglMultisampledFramebuffer);for(let rt=0;rt<lt.length;rt++){let V=lt[rt];K.__webglColorRenderbuffer[rt]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,K.__webglColorRenderbuffer[rt]);let xt=r.convert(V.format,V.colorSpace),B=r.convert(V.type),ot=T(V.internalFormat,xt,B,V.normalized,V.colorSpace,P.isXRRenderTarget===!0),st=be(P);n.renderbufferStorageMultisample(n.RENDERBUFFER,st,ot,P.width,P.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+rt,n.RENDERBUFFER,K.__webglColorRenderbuffer[rt])}n.bindRenderbuffer(n.RENDERBUFFER,null),P.depthBuffer&&(K.__webglDepthRenderbuffer=n.createRenderbuffer(),ne(K.__webglDepthRenderbuffer,P,!0)),e.bindFramebuffer(n.FRAMEBUFFER,null)}}if(Et){e.bindTexture(n.TEXTURE_CUBE_MAP,pt.__webglTexture),oe(n.TEXTURE_CUBE_MAP,S);for(let rt=0;rt<6;rt++)if(S.mipmaps.length>0)for(let V=0;V<S.mipmaps.length;V++)wt(K.__webglFramebuffer[rt][V],P,S,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+rt,V);else wt(K.__webglFramebuffer[rt],P,S,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+rt,0);w(S)?v(n.TEXTURE_CUBE_MAP):S.mipmaps.length>0&&n.texParameteri(n.TEXTURE_CUBE_MAP,n.TEXTURE_MAX_LEVEL,S.mipmaps.length-1),e.unbindTexture()}else if(ft){for(let rt=0,V=lt.length;rt<V;rt++){let xt=lt[rt],B=i.get(xt),ot=n.TEXTURE_2D;(P.isWebGL3DRenderTarget||P.isWebGLArrayRenderTarget)&&(ot=P.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(ot,B.__webglTexture),oe(ot,xt),wt(K.__webglFramebuffer,P,xt,n.COLOR_ATTACHMENT0+rt,ot,0),w(xt)&&v(ot)}e.unbindTexture()}else{let rt=n.TEXTURE_2D;if((P.isWebGL3DRenderTarget||P.isWebGLArrayRenderTarget)&&(rt=P.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(rt,pt.__webglTexture),oe(rt,S),S.mipmaps.length>0)for(let V=0;V<S.mipmaps.length;V++)wt(K.__webglFramebuffer[V],P,S,n.COLOR_ATTACHMENT0,rt,V);else wt(K.__webglFramebuffer,P,S,n.COLOR_ATTACHMENT0,rt,0);w(S)?v(rt):S.mipmaps.length>0&&n.texParameteri(rt,n.TEXTURE_MAX_LEVEL,S.mipmaps.length-1),e.unbindTexture()}P.depthBuffer&&le(P)}function k(P){let S=P.textures;for(let K=0,pt=S.length;K<pt;K++){let lt=S[K];if(w(lt)&&lt.mipmapsAutoUpdate===!0){let Et=R(P),ft=i.get(lt).__webglTexture;e.bindTexture(Et,ft),v(Et),e.unbindTexture()}}}let Le=[];function me(P){if(P.samples>0){if(It(P)===!1){let S=P.textures,K=P.width,pt=P.height,lt=n.COLOR_BUFFER_BIT,Et=P.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,ft=i.get(P),rt=S.length>1;if(rt)for(let xt=0;xt<S.length;xt++)e.bindFramebuffer(n.FRAMEBUFFER,ft.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+xt,n.RENDERBUFFER,null),e.bindFramebuffer(n.FRAMEBUFFER,ft.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+xt,n.TEXTURE_2D,null,0);e.bindFramebuffer(n.READ_FRAMEBUFFER,ft.__webglMultisampledFramebuffer),P.texture.mipmaps.length>0?e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ft.__webglFramebuffer[0]):e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ft.__webglFramebuffer);for(let xt=0;xt<S.length;xt++){if(P.resolveDepthBuffer&&(P.depthBuffer&&(lt|=n.DEPTH_BUFFER_BIT),P.stencilBuffer&&P.resolveStencilBuffer&&(lt|=n.STENCIL_BUFFER_BIT)),rt){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,ft.__webglColorRenderbuffer[xt]);let B=i.get(S[xt]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,B,0)}n.blitFramebuffer(0,0,K,pt,0,0,K,pt,lt,n.NEAREST),l===!0&&(Le.length=0,Le.push(n.COLOR_ATTACHMENT0+xt),P.depthBuffer&&P.storeMultisampledDepthBuffer===!1&&Le.push(Et),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Le))}if(e.bindFramebuffer(n.READ_FRAMEBUFFER,null),e.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),rt)for(let xt=0;xt<S.length;xt++){e.bindFramebuffer(n.FRAMEBUFFER,ft.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+xt,n.RENDERBUFFER,ft.__webglColorRenderbuffer[xt]);let B=i.get(S[xt]).__webglTexture;e.bindFramebuffer(n.FRAMEBUFFER,ft.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+xt,n.TEXTURE_2D,B,0)}e.bindFramebuffer(n.DRAW_FRAMEBUFFER,ft.__webglMultisampledFramebuffer)}else if(P.depthBuffer&&P.storeMultisampledDepthBuffer===!1&&l){let S=P.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[S])}}}function be(P){return Math.min(s.maxSamples,P.samples)}function It(P){let S=i.get(P);return P.samples>0&&t.has("WEBGL_multisampled_render_to_texture")===!0&&S.__useRenderToTexture!==!1}function ge(P){let S=o.render.frame;h.get(P)!==S&&(h.set(P,S),P.update())}function qt(P,S){let K=P.colorSpace,pt=P.format,lt=P.type;return P.isCompressedTexture===!0||P.isVideoTexture===!0||K!==Vr&&K!==Ai&&(ve.getTransfer(K)===Pe?(pt!==Yn||lt!==_n)&&ee("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):se("WebGLTextures: Unsupported texture color space:",K)),S}function kt(P){return typeof HTMLImageElement<"u"&&P instanceof HTMLImageElement?(c.width=P.naturalWidth||P.width,c.height=P.naturalHeight||P.height):typeof VideoFrame<"u"&&P instanceof VideoFrame?(c.width=P.displayWidth,c.height=P.displayHeight):(c.width=P.width,c.height=P.height),c}this.allocateTextureUnit=Ft,this.resetTextureUnits=tt,this.getTextureUnits=ht,this.setTextureUnits=St,this.setTexture2D=Pt,this.setTexture2DArray=Dt,this.setTexture3D=Ht,this.setTextureCube=Rt,this.rebindTextures=Ot,this.setupRenderTarget=Kt,this.updateRenderTargetMipmap=k,this.updateMultisampleRenderTarget=me,this.setupDepthRenderbuffer=le,this.setupFrameBufferTexture=wt,this.useMultisampledRTT=It,this.dispose=N}function Gy(n,t){function e(i,s=Ai){let r,o=ve.getTransfer(s);if(i===_n)return n.UNSIGNED_BYTE;if(i===gl)return n.UNSIGNED_SHORT_4_4_4_4;if(i===_l)return n.UNSIGNED_SHORT_5_5_5_1;if(i===Bh)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===kh)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===Fh)return n.BYTE;if(i===Oh)return n.SHORT;if(i===pr)return n.UNSIGNED_SHORT;if(i===ml)return n.INT;if(i===Xn)return n.UNSIGNED_INT;if(i===On)return n.FLOAT;if(i===qn)return n.HALF_FLOAT;if(i===zh)return n.ALPHA;if(i===Hh)return n.RGB;if(i===Yn)return n.RGBA;if(i===yi)return n.DEPTH_COMPONENT;if(i===Ei)return n.DEPTH_STENCIL;if(i===xl)return n.RED;if(i===yl)return n.RED_INTEGER;if(i===Qi)return n.RG;if(i===vl)return n.RG_INTEGER;if(i===Ml)return n.RGBA_INTEGER;if(i===Eo||i===Ao||i===Ro||i===Co)if(o===Pe)if(r=t.get("WEBGL_compressed_texture_s3tc_srgb"),r!==null){if(i===Eo)return r.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Ao)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Ro)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Co)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(r=t.get("WEBGL_compressed_texture_s3tc"),r!==null){if(i===Eo)return r.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Ao)return r.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Ro)return r.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Co)return r.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===Sl||i===bl||i===wl||i===Tl)if(r=t.get("WEBGL_compressed_texture_pvrtc"),r!==null){if(i===Sl)return r.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===bl)return r.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===wl)return r.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===Tl)return r.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===El||i===Al||i===Rl||i===Cl||i===Pl||i===Po||i===Il)if(r=t.get("WEBGL_compressed_texture_etc"),r!==null){if(i===El||i===Al)return o===Pe?r.COMPRESSED_SRGB8_ETC2:r.COMPRESSED_RGB8_ETC2;if(i===Rl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:r.COMPRESSED_RGBA8_ETC2_EAC;if(i===Cl)return r.COMPRESSED_R11_EAC;if(i===Pl)return r.COMPRESSED_SIGNED_R11_EAC;if(i===Po)return r.COMPRESSED_RG11_EAC;if(i===Il)return r.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===Ll||i===Dl||i===Nl||i===Ul||i===Fl||i===Ol||i===Bl||i===kl||i===zl||i===Hl||i===Gl||i===Vl||i===Wl||i===Xl)if(r=t.get("WEBGL_compressed_texture_astc"),r!==null){if(i===Ll)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:r.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===Dl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:r.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Nl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:r.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===Ul)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:r.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Fl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:r.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===Ol)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:r.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===Bl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:r.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===kl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:r.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===zl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:r.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===Hl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:r.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===Gl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:r.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===Vl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:r.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===Wl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:r.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===Xl)return o===Pe?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:r.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===ql||i===Yl||i===$l)if(r=t.get("EXT_texture_compression_bptc"),r!==null){if(i===ql)return o===Pe?r.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:r.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===Yl)return r.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===$l)return r.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===Zl||i===Jl||i===Io||i===Kl)if(r=t.get("EXT_texture_compression_rgtc"),r!==null){if(i===Zl)return r.COMPRESSED_RED_RGTC1_EXT;if(i===Jl)return r.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===Io)return r.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===Kl)return r.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===Es?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:e}}var Vy=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,Wy=`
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

}`,fu=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(t,e){if(this.texture===null){let i=new eo(t.texture);(t.depthNear!==e.depthNear||t.depthFar!==e.depthFar)&&(this.depthNear=t.depthNear,this.depthFar=t.depthFar),this.texture=i}}getMesh(t){if(this.texture!==null&&this.mesh===null){let e=t.cameras[0].viewport,i=new Fn({vertexShader:Vy,fragmentShader:Wy,uniforms:{depthColor:{value:this.texture},depthWidth:{value:e.z},depthHeight:{value:e.w}}});this.mesh=new Se(new bi(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},du=class extends ei{constructor(t,e){super();let i=this,s=null,r=1,o=null,a="local-floor",l=1,c=null,h=null,d=null,u=null,f=null,_=null,M=typeof XRWebGLBinding<"u",m=new fu,g={},x=e.getContextAttributes(),w=null,v=null,R=[],T=[],p=new Mt,y=null,E=null,A=new ln;A.viewport=new Fe;let C=new ln;C.viewport=new Fe;let O=[A,C],H=new cl,U=null,N=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(J){let Pt=R[J];return Pt===void 0&&(Pt=new ar,R[J]=Pt),Pt.getTargetRaySpace()},this.getControllerGrip=function(J){let Pt=R[J];return Pt===void 0&&(Pt=new ar,R[J]=Pt),Pt.getGripSpace()},this.getHand=function(J){let Pt=R[J];return Pt===void 0&&(Pt=new ar,R[J]=Pt),Pt.getHandSpace()};function F(J){let Pt=T.indexOf(J.inputSource);if(Pt===-1)return;let Dt=R[Pt];Dt!==void 0&&(Dt.update(J.inputSource,J.frame,c||o),Dt.dispatchEvent({type:J.type,data:J.inputSource}))}function L(){s.removeEventListener("select",F),s.removeEventListener("selectstart",F),s.removeEventListener("selectend",F),s.removeEventListener("squeeze",F),s.removeEventListener("squeezestart",F),s.removeEventListener("squeezeend",F),s.removeEventListener("end",L),s.removeEventListener("inputsourceschange",q);for(let J=0;J<R.length;J++){let Pt=T[J];Pt!==null&&(T[J]=null,R[J].disconnect(Pt))}U=null,N=null,m.reset();for(let J in g)delete g[J];if(t.setRenderTarget(w),f=null,u=null,d=null,s=null,v=null,Ft.stop(),i.isPresenting=!1,t.setPixelRatio(y),t.setSize(p.width,p.height,!1),E!==null){let J=E.camera;J.fov=E.fov,J.zoom=E.zoom,J.updateProjectionMatrix(),E=null}i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(J){r=J,i.isPresenting===!0&&ee("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(J){a=J,i.isPresenting===!0&&ee("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return c||o},this.setReferenceSpace=function(J){c=J},this.getBaseLayer=function(){return u!==null?u:f},this.getBinding=function(){return d===null&&M&&(d=new XRWebGLBinding(s,e)),d},this.getFrame=function(){return _},this.getSession=function(){return s},this.setSession=async function(J){if(s=J,s!==null){if(w=t.getRenderTarget(),s.addEventListener("select",F),s.addEventListener("selectstart",F),s.addEventListener("selectend",F),s.addEventListener("squeeze",F),s.addEventListener("squeezestart",F),s.addEventListener("squeezeend",F),s.addEventListener("end",L),s.addEventListener("inputsourceschange",q),x.xrCompatible!==!0&&await e.makeXRCompatible(),y=t.getPixelRatio(),t.getSize(p),M&&"createProjectionLayer"in XRWebGLBinding.prototype){let Dt=null,Ht=null,Rt=null;x.depth&&(Rt=x.stencil?e.DEPTH24_STENCIL8:e.DEPTH_COMPONENT24,Dt=x.stencil?Ei:yi,Ht=x.stencil?Es:Xn);let Yt={colorFormat:e.RGBA8,depthFormat:Rt,scaleFactor:r};d=this.getBinding(),u=d.createProjectionLayer(Yt),s.updateRenderState({layers:[u]}),t.setPixelRatio(1),t.setSize(u.textureWidth,u.textureHeight,!1),v=new wn(u.textureWidth,u.textureHeight,{format:Yn,type:_n,depthTexture:new Si(u.textureWidth,u.textureHeight,Ht,void 0,void 0,void 0,void 0,void 0,void 0,Dt),stencilBuffer:x.stencil,colorSpace:t.outputColorSpace,samples:x.antialias?4:0,resolveDepthBuffer:u.ignoreDepthValues===!1,resolveStencilBuffer:u.ignoreDepthValues===!1,storeMultisampledDepthBuffer:u.ignoreDepthValues===!1,storeMultisampledStencilBuffer:u.ignoreDepthValues===!1})}else{let Dt={antialias:x.antialias,alpha:!0,depth:x.depth,stencil:x.stencil,framebufferScaleFactor:r};f=new XRWebGLLayer(s,e,Dt),s.updateRenderState({baseLayer:f}),t.setPixelRatio(1),t.setSize(f.framebufferWidth,f.framebufferHeight,!1),v=new wn(f.framebufferWidth,f.framebufferHeight,{format:Yn,type:_n,colorSpace:t.outputColorSpace,stencilBuffer:x.stencil,resolveDepthBuffer:f.ignoreDepthValues===!1,resolveStencilBuffer:f.ignoreDepthValues===!1,storeMultisampledDepthBuffer:f.ignoreDepthValues===!1,storeMultisampledStencilBuffer:f.ignoreDepthValues===!1})}v.isXRRenderTarget=!0,this.setFoveation(l),c=null,o=await s.requestReferenceSpace(a),Ft.setContext(s),Ft.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(s!==null)return s.environmentBlendMode},this.getDepthTexture=function(){return m.getDepthTexture()};function q(J){for(let Pt=0;Pt<J.removed.length;Pt++){let Dt=J.removed[Pt],Ht=T.indexOf(Dt);Ht>=0&&(T[Ht]=null,R[Ht].disconnect(Dt))}for(let Pt=0;Pt<J.added.length;Pt++){let Dt=J.added[Pt],Ht=T.indexOf(Dt);if(Ht===-1){for(let Yt=0;Yt<R.length;Yt++)if(Yt>=T.length){T.push(Dt),Ht=Yt;break}else if(T[Yt]===null){T[Yt]=Dt,Ht=Yt;break}if(Ht===-1)break}let Rt=R[Ht];Rt&&Rt.connect(Dt)}}function X(J,Pt){Pt===null?J.matrixWorld.copy(J.matrix):J.matrixWorld.multiplyMatrices(Pt.matrixWorld,J.matrix),J.matrixWorldInverse.copy(J.matrixWorld).invert()}this.updateCamera=function(J){if(s===null)return;let Pt=J.near,Dt=J.far;m.texture!==null&&(m.depthNear>0&&(Pt=m.depthNear),m.depthFar>0&&(Dt=m.depthFar)),H.near=C.near=A.near=Pt,H.far=C.far=A.far=Dt,(U!==H.near||N!==H.far)&&(s.updateRenderState({depthNear:H.near,depthFar:H.far}),U=H.near,N=H.far),H.layers.mask=J.layers.mask|6,A.layers.mask=H.layers.mask&-5,C.layers.mask=H.layers.mask&-3;let Ht=J.parent,Rt=H.cameras;X(H,Ht);for(let Yt=0;Yt<Rt.length;Yt++)X(Rt[Yt],Ht);H.projectionMatrix.copy(A.projectionMatrix),H.projectionMatrixInverse.copy(A.projectionMatrixInverse),E===null&&J.isPerspectiveCamera&&(E={camera:J,fov:J.fov,zoom:J.zoom}),tt(J,H,Ht)};function tt(J,Pt,Dt){Dt===null?J.matrix.copy(Pt.matrixWorld):(J.matrix.copy(Dt.matrixWorld),J.matrix.invert(),J.matrix.multiply(Pt.matrixWorld)),J.matrix.decompose(J.position,J.quaternion,J.scale),J.updateMatrixWorld(!0),J.projectionMatrix.copy(Pt.projectionMatrix),J.projectionMatrixInverse.copy(Pt.projectionMatrixInverse),J.isPerspectiveCamera&&(J.fov=ka*2*Math.atan(1/J.projectionMatrix.elements[5]),J.zoom=1)}this.getCamera=function(){return H},this.getFoveation=function(){if(!(u===null&&f===null))return l},this.setFoveation=function(J){l=J,u!==null&&(u.fixedFoveation=J),f!==null&&f.fixedFoveation!==void 0&&(f.fixedFoveation=J)},this.hasDepthSensing=function(){return m.texture!==null},this.getDepthSensingMesh=function(){return m.getMesh(H)},this.getCameraTexture=function(J){return g[J]};let ht=null;function St(J,Pt){if(h=Pt.getViewerPose(c||o),_=Pt,h!==null){let Dt=h.views;f!==null&&(t.setRenderTargetFramebuffer(v,f.framebuffer),t.setRenderTarget(v));let Ht=!1;Dt.length!==H.cameras.length&&(H.cameras.length=0,Ht=!0);for(let Jt=0;Jt<Dt.length;Jt++){let oe=Dt[Jt],pe=null;if(f!==null)pe=f.getViewport(oe);else{let _t=d.getViewSubImage(u,oe);pe=_t.viewport,Jt===0&&(t.setRenderTargetTextures(v,_t.colorTexture,_t.depthStencilTexture),t.setRenderTarget(v))}let ut=O[Jt];ut===void 0&&(ut=new ln,ut.layers.enable(Jt),ut.viewport=new Fe,O[Jt]=ut),ut.matrix.fromArray(oe.transform.matrix),ut.matrix.decompose(ut.position,ut.quaternion,ut.scale),ut.projectionMatrix.fromArray(oe.projectionMatrix),ut.projectionMatrixInverse.copy(ut.projectionMatrix).invert(),ut.viewport.set(pe.x,pe.y,pe.width,pe.height),Jt===0&&(H.matrix.copy(ut.matrix),H.matrix.decompose(H.position,H.quaternion,H.scale)),Ht===!0&&H.cameras.push(ut)}let Rt=s.enabledFeatures;if(Rt&&Rt.includes("depth-sensing")&&s.depthUsage=="gpu-optimized"&&M){d=i.getBinding();let Jt=d.getDepthInformation(Dt[0]);Jt&&Jt.isValid&&Jt.texture&&m.init(Jt,s.renderState)}if(Rt&&Rt.includes("camera-access")&&M){t.state.unbindTexture(),d=i.getBinding();for(let Jt=0;Jt<Dt.length;Jt++){let oe=Dt[Jt].camera;if(oe){let pe=g[oe];pe||(pe=new eo,g[oe]=pe);let ut=d.getCameraImage(oe);pe.sourceTexture=ut}}}}for(let Dt=0;Dt<R.length;Dt++){let Ht=T[Dt],Rt=R[Dt];Ht!==null&&Rt!==void 0&&Rt.update(Ht,Pt,c||o)}ht&&ht(J,Pt),Pt.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:Pt}),_=null}let Ft=new Hd;Ft.setAnimationLoop(St),this.setAnimationLoop=function(J){ht=J},this.dispose=function(){}}},Xy=new Ie,Kd=new ce;Kd.set(-1,0,0,0,1,0,0,0,1);function qy(n,t){function e(m,g){m.matrixAutoUpdate===!0&&m.updateMatrix(),g.value.copy(m.matrix)}function i(m,g){g.color.getRGB(m.fogColor.value,Zh(n)),g.isFog?(m.fogNear.value=g.near,m.fogFar.value=g.far):g.isFogExp2&&(m.fogDensity.value=g.density)}function s(m,g,x,w,v){g.isNodeMaterial?g.uniformsNeedUpdate=!1:g.isMeshBasicMaterial?r(m,g):g.isMeshLambertMaterial?(r(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshToonMaterial?(r(m,g),d(m,g)):g.isMeshPhongMaterial?(r(m,g),h(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshStandardMaterial?(r(m,g),u(m,g),g.isMeshPhysicalMaterial&&f(m,g,v)):g.isMeshMatcapMaterial?(r(m,g),_(m,g)):g.isMeshDepthMaterial?r(m,g):g.isMeshDistanceMaterial?(r(m,g),M(m,g)):g.isMeshNormalMaterial?r(m,g):g.isLineBasicMaterial?(o(m,g),g.isLineDashedMaterial&&a(m,g)):g.isPointsMaterial?l(m,g,x,w):g.isSpriteMaterial?c(m,g):g.isShadowMaterial?(m.color.value.copy(g.color),m.opacity.value=g.opacity):g.isShaderMaterial&&(g.uniformsNeedUpdate=!1)}function r(m,g){m.opacity.value=g.opacity,g.color&&m.diffuse.value.copy(g.color),g.emissive&&m.emissive.value.copy(g.emissive).multiplyScalar(g.emissiveIntensity),g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.bumpMap&&(m.bumpMap.value=g.bumpMap,e(g.bumpMap,m.bumpMapTransform),m.bumpScale.value=g.bumpScale,g.side===nn&&(m.bumpScale.value*=-1)),g.normalMap&&(m.normalMap.value=g.normalMap,e(g.normalMap,m.normalMapTransform),m.normalScale.value.copy(g.normalScale),g.side===nn&&m.normalScale.value.negate()),g.displacementMap&&(m.displacementMap.value=g.displacementMap,e(g.displacementMap,m.displacementMapTransform),m.displacementScale.value=g.displacementScale,m.displacementBias.value=g.displacementBias),g.emissiveMap&&(m.emissiveMap.value=g.emissiveMap,e(g.emissiveMap,m.emissiveMapTransform)),g.specularMap&&(m.specularMap.value=g.specularMap,e(g.specularMap,m.specularMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest);let x=t.get(g),w=x.envMap,v=x.envMapRotation;w&&(m.envMap.value=w,m.envMapRotation.value.setFromMatrix4(Xy.makeRotationFromEuler(v)).transpose(),w.isCubeTexture&&w.isRenderTargetTexture===!1&&m.envMapRotation.value.premultiply(Kd),m.reflectivity.value=g.reflectivity,m.ior.value=g.ior,m.refractionRatio.value=g.refractionRatio),g.lightMap&&(m.lightMap.value=g.lightMap,m.lightMapIntensity.value=g.lightMapIntensity,e(g.lightMap,m.lightMapTransform)),g.aoMap&&(m.aoMap.value=g.aoMap,m.aoMapIntensity.value=g.aoMapIntensity,e(g.aoMap,m.aoMapTransform))}function o(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform))}function a(m,g){m.dashSize.value=g.dashSize,m.totalSize.value=g.dashSize+g.gapSize,m.scale.value=g.scale}function l(m,g,x,w){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.size.value=g.size*x,m.scale.value=w*.5,g.map&&(m.map.value=g.map,e(g.map,m.uvTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function c(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.rotation.value=g.rotation,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function h(m,g){m.specular.value.copy(g.specular),m.shininess.value=Math.max(g.shininess,1e-4)}function d(m,g){g.gradientMap&&(m.gradientMap.value=g.gradientMap)}function u(m,g){m.metalness.value=g.metalness,g.metalnessMap&&(m.metalnessMap.value=g.metalnessMap,e(g.metalnessMap,m.metalnessMapTransform)),m.roughness.value=g.roughness,g.roughnessMap&&(m.roughnessMap.value=g.roughnessMap,e(g.roughnessMap,m.roughnessMapTransform)),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)}function f(m,g,x){m.ior.value=g.ior,g.diffuseRoughness>0&&(m.diffuseRoughness.value=g.diffuseRoughness,g.diffuseRoughnessMap&&(m.diffuseRoughnessMap.value=g.diffuseRoughnessMap,e(g.diffuseRoughnessMap,m.diffuseRoughnessMapTransform))),g.sheen>0&&(m.sheenColor.value.copy(g.sheenColor).multiplyScalar(g.sheen),m.sheenRoughness.value=g.sheenRoughness,g.sheenColorMap&&(m.sheenColorMap.value=g.sheenColorMap,e(g.sheenColorMap,m.sheenColorMapTransform)),g.sheenRoughnessMap&&(m.sheenRoughnessMap.value=g.sheenRoughnessMap,e(g.sheenRoughnessMap,m.sheenRoughnessMapTransform))),g.clearcoat>0&&(m.clearcoat.value=g.clearcoat,m.clearcoatRoughness.value=g.clearcoatRoughness,g.clearcoatMap&&(m.clearcoatMap.value=g.clearcoatMap,e(g.clearcoatMap,m.clearcoatMapTransform)),g.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=g.clearcoatRoughnessMap,e(g.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),g.clearcoatNormalMap&&(m.clearcoatNormalMap.value=g.clearcoatNormalMap,e(g.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(g.clearcoatNormalScale),g.side===nn&&m.clearcoatNormalScale.value.negate())),g.dispersion>0&&(m.dispersion.value=g.dispersion),g.retroreflectivity>0&&(m.retroreflectivity.value=g.retroreflectivity),g.iridescence>0&&(m.iridescence.value=g.iridescence,m.iridescenceIOR.value=g.iridescenceIOR,m.iridescenceThicknessMinimum.value=g.iridescenceThicknessMinimum,m.iridescenceThicknessMaximum.value=g.iridescenceThicknessMaximum,g.iridescenceMap&&(m.iridescenceMap.value=g.iridescenceMap,e(g.iridescenceMap,m.iridescenceMapTransform)),g.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=g.iridescenceThicknessMap,e(g.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),g.transmission>0&&(m.transmission.value=g.transmission,m.transmissionSamplerMap.value=x.texture,m.transmissionSamplerSize.value.set(x.width,x.height),g.transmissionMap&&(m.transmissionMap.value=g.transmissionMap,e(g.transmissionMap,m.transmissionMapTransform)),m.thickness.value=g.thickness,g.thicknessMap&&(m.thicknessMap.value=g.thicknessMap,e(g.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=g.attenuationDistance,m.attenuationColor.value.copy(g.attenuationColor)),g.anisotropy>0&&(m.anisotropyVector.value.set(g.anisotropy*Math.cos(g.anisotropyRotation),g.anisotropy*Math.sin(g.anisotropyRotation)),g.anisotropyMap&&(m.anisotropyMap.value=g.anisotropyMap,e(g.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=g.specularIntensity,m.specularColor.value.copy(g.specularColor),g.specularColorMap&&(m.specularColorMap.value=g.specularColorMap,e(g.specularColorMap,m.specularColorMapTransform)),g.specularIntensityMap&&(m.specularIntensityMap.value=g.specularIntensityMap,e(g.specularIntensityMap,m.specularIntensityMapTransform))}function _(m,g){g.matcap&&(m.matcap.value=g.matcap)}function M(m,g){let x=t.get(g).light;m.referencePosition.value.setFromMatrixPosition(x.matrixWorld),m.nearDistance.value=x.shadow.camera.near,m.farDistance.value=x.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:s}}function Yy(n,t,e,i){let s={},r={};function o(x,w){let v=w.program;i.uniformBlockBinding(x,v,s[x.id])}function a(x,w){let v=s[x.id];v===void 0&&(_(x),v=l(x),s[x.id]=v,x.addEventListener("dispose",m));let R=w.program;i.updateUBOMapping(x,R);let T=t.render.frame;r[x.id]!==T&&(c(x),r[x.id]=T)}function l(x){let w=n.createBuffer(),v=x.__size,R=x.usage;return n.bindBuffer(n.UNIFORM_BUFFER,w),n.bufferData(n.UNIFORM_BUFFER,v,R),n.bindBuffer(n.UNIFORM_BUFFER,null),w}function c(x){let w=s[x.id],v=x.uniforms,R=x.__cache;n.bindBuffer(n.UNIFORM_BUFFER,w);for(let T=0,p=v.length;T<p;T++){let y=v[T];if(Array.isArray(y))for(let E=0,A=y.length;E<A;E++)h(y[E],T,E,R);else h(y,T,0,R)}n.bindBuffer(n.UNIFORM_BUFFER,null)}function h(x,w,v,R){if(u(x,w,v,R)===!0){let T=x.__offset,p=x.value;if(Array.isArray(p)){let y=0;for(let E=0;E<p.length;E++){let A=p[E],C=M(A,!0);d(A,x.__data,y),y+=C.storage/Float32Array.BYTES_PER_ELEMENT}}else d(p,x.__data,0);n.bufferSubData(n.UNIFORM_BUFFER,T,x.__data)}}function d(x,w,v){typeof x=="number"||typeof x=="boolean"?w[v]=x:x.isMatrix3?(w[v]=x.elements[0],w[v+1]=x.elements[1],w[v+2]=x.elements[2],w[v+3]=0,w[v+4]=x.elements[3],w[v+5]=x.elements[4],w[v+6]=x.elements[5],w[v+7]=0,w[v+8]=x.elements[6],w[v+9]=x.elements[7],w[v+10]=x.elements[8],w[v+11]=0):ArrayBuffer.isView(x)?w.set(x.subarray(0,w.length-v),v):x.toArray(w,v)}function u(x,w,v,R){let T=x.value,p=w+"_"+v;if(Array.isArray(T)){R[p]===void 0&&(R[p]=[]);let y=R[p],E=!1;for(let A=0;A<T.length;A++)f(T[A],y,A)===!0&&(E=!0);return E}return f(T,R,p)}function f(x,w,v){if(w[v]===void 0)return typeof x=="number"||typeof x=="boolean"?w[v]=x:ArrayBuffer.isView(x)?w[v]=x.slice():w[v]=x.clone(),!0;{let R=w[v];if(typeof x=="number"||typeof x=="boolean"){if(R!==x)return w[v]=x,!0}else{if(ArrayBuffer.isView(x))return!0;if(R.equals(x)===!1)return R.copy(x),!0}}return!1}function _(x){let w=x.uniforms,v=0,R=16;for(let p=0,y=w.length;p<y;p++){let E=Array.isArray(w[p])?w[p]:[w[p]];for(let A=0,C=E.length;A<C;A++){let O=E[A],H=Array.isArray(O.value)?O.value:[O.value],U=Array.isArray(w[p])||Array.isArray(O.value),N=v;for(let L=0,q=H.length;L<q;L++){let X=H[L],tt=M(X,U),ht=v%R,St=ht%tt.boundary,Ft=ht+St;v+=St,Ft!==0&&R-Ft<tt.storage&&(v+=R-Ft),L===0&&(N=v),v+=tt.storage}let F=O.type==="int"?Int32Array:O.type==="uint"?Uint32Array:Float32Array;O.__data=new F((v-N)/Float32Array.BYTES_PER_ELEMENT),O.__offset=N}}let T=v%R;return T>0&&(v+=R-T),x.__size=v,x.__cache={},this}function M(x,w){let v={boundary:0,storage:0};return typeof x=="number"||typeof x=="boolean"?(v.boundary=4,v.storage=4):x.isVector2?(v.boundary=8,v.storage=8):x.isVector3||x.isColor?(v.boundary=16,v.storage=12):x.isVector4?(v.boundary=16,v.storage=16):x.isMatrix3?(v.boundary=16,v.storage=48):x.isMatrix4?(v.boundary=16,v.storage=64):x.isTexture?ee("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(x)?(v.boundary=16,v.storage=x.byteLength):ee("WebGLRenderer: Unsupported uniform value type.",x),w===!0&&(v.boundary=16,v.storage=Math.ceil(v.storage/16)*16),v}function m(x){let w=x.target;w.removeEventListener("dispose",m),n.deleteBuffer(s[w.id]),delete s[w.id],delete r[w.id]}function g(){for(let x in s)n.deleteBuffer(s[x]);s={},r={}}return{bind:o,update:a,dispose:g}}var $y=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),ri=null;function Zy(){return ri===null&&(ri=new Jr($y,16,16,Qi,qn),ri.name="DFG_LUT",ri.minFilter=dn,ri.magFilter=dn,ri.wrapS=jn,ri.wrapT=jn,ri.generateMipmaps=!1,ri.needsUpdate=!0),ri}var tc=class{constructor(t={}){let{canvas:e=ad(),context:i=null,depth:s=!0,stencil:r=!1,alpha:o=!1,antialias:a=!1,premultipliedAlpha:l=!0,preserveDrawingBuffer:c=!1,powerPreference:h="default",failIfMajorPerformanceCaveat:d=!1,reversedDepthBuffer:u=!1,outputBufferType:f=_n}=t;this.isWebGLRenderer=!0;let _;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");_=i.getContextAttributes().alpha}else _=o;let M=f,m=new Set([Ml,vl,yl]),g=new Set([_n,Xn,pr,Es,gl,_l]),x=new Uint32Array(4),w=new Int32Array(4),v={textures:[],min:[],max:[],resolution:[]},R=null,T=null,p=[],y=[],E=null;this.domElement=e,this.debug={checkShaderErrors:!0,diagnostics:{keywords:!1},onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=si,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let A=this,C=!1,O=null,H=null,U=null,N=null;this._outputColorSpace=fn;let F=0,L=0,q=null,X=-1,tt=null,ht=new Fe,St=new Fe,Ft=null,J=new fe(0),Pt=0,Dt=e.width,Ht=e.height,Rt=1,Yt=null,ye=null,Jt=new Fe(0,0,Dt,Ht),oe=new Fe(0,0,Dt,Ht),pe=!1,ut=new Xi,_t=new Va,mt=!1,Nt=!1,wt=new Ie,ne=new Y,Bt=new Fe,le={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},Ot=!1;function Kt(){return q===null?Rt:1}let k=i;function Le(b,G){return e.getContext(b,G)}let me,be,It,ge,qt,kt,P,S,K,pt,lt,Et,ft,rt,V,xt,B,ot,st,gt,vt,yt,Vt;try{let b={alpha:!0,depth:s,stencil:r,antialias:a,premultipliedAlpha:l,preserveDrawingBuffer:c,powerPreference:h,failIfMajorPerformanceCaveat:d};if("setAttribute"in e&&e.setAttribute("data-engine",`three.js r${"187"}`),e.addEventListener("webglcontextlost",Wt,!1),e.addEventListener("webglcontextrestored",he,!1),e.addEventListener("webglcontextcreationerror",I,!1),k===null){let G="webgl2";if(k=Le(G,b),k===null)throw Le(G)?new Error("THREE.WebGLRenderer: Error creating WebGL context with your selected attributes."):new Error("THREE.WebGLRenderer: Error creating WebGL context.")}$t()}catch(b){throw e.removeEventListener("webglcontextlost",Wt,!1),e.removeEventListener("webglcontextrestored",he,!1),e.removeEventListener("webglcontextcreationerror",I,!1),se("WebGLRenderer: "+b.message),b}function $t(){me=new ox(k),me.init(),vt=new Gy(k,me),be=new Z_(k,me,t,vt),It=new zy(k,me),be.reversedDepthBuffer&&u&&It.buffers.depth.setReversed(!0),H=k.createFramebuffer(),U=k.createFramebuffer(),N=k.createFramebuffer(),ge=new cx(k),qt=new Ey,kt=new Hy(k,me,It,qt,be,vt,ge),P=new rx(A),S=new ug(k),yt=new Y_(k,S),K=new ax(k,S,ge,yt),pt=new ux(k,K,S,yt,ge),ot=new hx(k,be,kt),V=new J_(qt),lt=new Ty(A,P,me,be,yt,V),Et=new qy(A,qt),ft=new Ry,rt=new Ny(me),B=new q_(A,P,It,pt,_,l),xt=new ky(A,pt,be),Vt=new Yy(k,ge,be,It),st=new $_(k,me,ge),gt=new lx(k,me,ge),ge.programs=lt.programs,A.capabilities=be,A.extensions=me,A.properties=qt,A.renderLists=ft,A.shadowMap=xt,A.state=It,A.info=ge}M!==_n&&(E=new dx(M,e.width,e.height,a,s,r));let dt=new du(A,k);this.xr=dt,this.getContext=function(){return k},this.getContextAttributes=function(){return k.getContextAttributes()},this.forceContextLoss=function(){let b=me.get("WEBGL_lose_context");b&&b.loseContext()},this.forceContextRestore=function(){let b=me.get("WEBGL_lose_context");b&&b.restoreContext()},this.getPixelRatio=function(){return Rt},this.setPixelRatio=function(b){b!==void 0&&(Rt=b,this.setSize(Dt,Ht,!1))},this.getSize=function(b){return b.set(Dt,Ht)},this.setSize=function(b,G,nt=!0){if(dt.isPresenting){ee("WebGLRenderer: Can't change size while VR device is presenting.");return}Dt=b,Ht=G,e.width=Math.floor(b*Rt),e.height=Math.floor(G*Rt),nt===!0&&(e.style.width=b+"px",e.style.height=G+"px"),E!==null&&E.setSize(e.width,e.height),this.setViewport(0,0,b,G)},this.getDrawingBufferSize=function(b){return b.set(Dt*Rt,Ht*Rt).floor()},this.setDrawingBufferSize=function(b,G,nt){Dt=b,Ht=G,Rt=nt,e.width=Math.floor(b*nt),e.height=Math.floor(G*nt),this.setViewport(0,0,b,G)},this.setEffects=function(b){if(M===_n){se("WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(b){for(let G=0;G<b.length;G++)if(b[G].isOutputPass===!0){ee("WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}E.setEffects(b||[])},this.getCurrentViewport=function(b){return b.copy(ht)},this.getViewport=function(b){return b.copy(Jt)},this.setViewport=function(b,G,nt,Z){b.isVector4?Jt.set(b.x,b.y,b.z,b.w):Jt.set(b,G,nt,Z),It.viewport(ht.copy(Jt).multiplyScalar(Kt()).round())},this.getScissor=function(b){return b.copy(oe)},this.setScissor=function(b,G,nt,Z){b.isVector4?oe.set(b.x,b.y,b.z,b.w):oe.set(b,G,nt,Z),It.scissor(St.copy(oe).multiplyScalar(Kt()).round())},this.getScissorTest=function(){return pe},this.setScissorTest=function(b){It.setScissorTest(pe=b)},this.setOpaqueSort=function(b){Yt=b},this.setTransparentSort=function(b){ye=b},this.getClearColor=function(b){return b.copy(B.getClearColor())},this.setClearColor=function(){B.setClearColor(...arguments)},this.getClearAlpha=function(){return B.getClearAlpha()},this.setClearAlpha=function(){B.setClearAlpha(...arguments)},this.clear=function(b=!0,G=!0,nt=!0){let Z=0;if(b){let j=!1;if(q!==null){let Lt=q.texture.format;j=m.has(Lt)}if(j){let Lt=q.texture.type,zt=g.has(Lt),Tt=B.getClearColor(),D=B.getClearAlpha(),z=Tt.r,W=Tt.g,Q=Tt.b;zt?(x[0]=z,x[1]=W,x[2]=Q,x[3]=D,k.clearBufferuiv(k.COLOR,0,x)):(w[0]=z,w[1]=W,w[2]=Q,w[3]=D,k.clearBufferiv(k.COLOR,0,w))}else Z|=k.COLOR_BUFFER_BIT}G&&(Z|=k.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),nt&&(Z|=k.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),Z!==0&&k.clear(Z)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(b){b.setRenderer(this),O=b},this.dispose=function(){e.removeEventListener("webglcontextlost",Wt,!1),e.removeEventListener("webglcontextrestored",he,!1),e.removeEventListener("webglcontextcreationerror",I,!1),B.dispose(),ft.dispose(),rt.dispose(),kt.dispose(),qt.dispose(),P.dispose(),pt.dispose(),K.dispose(),yt.dispose(),Vt.dispose(),lt.dispose(),dt.dispose(),dt.removeEventListener("sessionstart",Ge),dt.removeEventListener("sessionend",He),ie.stop()};function Wt(b){b.preventDefault(),qh("WebGLRenderer: Context Lost."),C=!0}function he(){qh("WebGLRenderer: Context Restored."),C=!1;let b=ge.autoReset,G=xt.enabled,nt=xt.autoUpdate,Z=xt.needsUpdate,j=xt.type;$t(),ge.autoReset=b,xt.enabled=G,xt.autoUpdate=nt,xt.needsUpdate=Z,xt.type=j}function I(b){se("WebGLRenderer: A WebGL context could not be created. Reason: ",b.statusMessage)}function $(b){let G=b.target;G.removeEventListener("dispose",$),at(G)}function at(b){bt(b),qt.remove(b)}function bt(b){let G=qt.get(b).programs;G!==void 0&&(G.forEach(function(nt){lt.releaseProgram(nt)}),b.isShaderMaterial&&lt.releaseShaderCache(b))}this.renderBufferDirect=function(b,G,nt,Z,j,Lt){G===null&&(G=le);let zt=j.isMesh&&j.matrixWorld.determinantAffine()<0,Tt=ta(b,G,nt,Z,j);It.setMaterial(Z,zt);let D=nt.index,z=1;if(Z.wireframe===!0){if(D=K.getWireframeAttribute(nt),D===void 0)return;z=2}let W=nt.drawRange,Q=nt.attributes.position,it=W.start*z,ct=(W.start+W.count)*z;Lt!==null&&(it=Math.max(it,Lt.start*z),ct=Math.min(ct,(Lt.start+Lt.count)*z)),D!==null?(it=Math.max(it,0),ct=Math.min(ct,D.count)):Q!=null&&(it=Math.max(it,0),ct=Math.min(ct,Q.count));let Ct=ct-it;if(Ct<0||Ct===1/0)return;yt.setup(j,Z,Tt,nt,D);let Gt,Xt=st;if(D!==null&&(Gt=S.get(D),Xt=gt,Xt.setIndex(Gt)),j.isMesh)Z.wireframe===!0?(It.setLineWidth(Z.wireframeLinewidth*Kt()),Xt.setMode(k.LINES)):Xt.setMode(k.TRIANGLES);else if(j.isLine){let Qt=Z.linewidth;Qt===void 0&&(Qt=1),It.setLineWidth(Qt*Kt()),j.isLineSegments?Xt.setMode(k.LINES):j.isLineLoop?Xt.setMode(k.LINE_LOOP):Xt.setMode(k.LINE_STRIP)}else j.isPoints?Xt.setMode(k.POINTS):j.isSprite&&Xt.setMode(k.TRIANGLES);if(j.isBatchedMesh)if(me.get("WEBGL_multi_draw"))Xt.renderMultiDraw(j._multiDrawStarts,j._multiDrawCounts,j._multiDrawCount);else{let Qt=j._multiDrawStarts,At=j._multiDrawCounts,re=j._multiDrawCount,te=D?S.get(D).bytesPerElement:1,Ne=qt.get(Z).currentProgram.getUniforms();for(let Ce=0;Ce<re;Ce++)Ne.setValue(k,"_gl_DrawID",Ce),Xt.render(Qt[Ce]/te,At[Ce])}else if(j.isInstancedMesh)Xt.renderInstances(it,Ct,j.count);else if(nt.isInstancedBufferGeometry){let Qt=nt._maxInstanceCount!==void 0?nt._maxInstanceCount:1/0,At=Math.min(nt.instanceCount,Qt);Xt.renderInstances(it,Ct,At)}else Xt.render(it,Ct)};function jt(b,G,nt,Z){O!==null&&b.isNodeMaterial&&O.setObject(Z,b),mt===!0&&V.setState(b,nt,!1),b.transparent===!0&&b.side===gn&&b.forceSinglePass===!1?(b.side=nn,b.needsUpdate=!0,Di(b,G,Z),b.side=Ki,b.needsUpdate=!0,Di(b,G,Z),b.side=gn):Di(b,G,Z)}this.compile=function(b,G,nt=null){nt===null&&(nt=b),O!==null&&O.renderStart(b,G,nt),T=rt.get(nt),T.init(G),y.push(T),nt.traverseVisible(function(j){j.isLight&&j.layers.test(G.layers)&&(T.pushLight(j),j.castShadow&&T.pushShadow(j))}),b!==nt&&b.traverseVisible(function(j){j.isLight&&j.layers.test(G.layers)&&(T.pushLight(j),j.castShadow&&T.pushShadow(j))}),T.setupLights(),O!==null&&O.updateLights(T.state.lightsArray),Nt=this.localClippingEnabled,mt=V.init(this.clippingPlanes,Nt),mt===!0&&V.setGlobalState(this.clippingPlanes,G),O!==null&&xt.render(T.state.shadowsArray,nt,G);let Z=new Set;return b.traverse(function(j){if(!(j.isMesh||j.isPoints||j.isLine||j.isSprite))return;let Lt=j.material;if(Lt)if(Array.isArray(Lt))for(let zt=0;zt<Lt.length;zt++){let Tt=Lt[zt];jt(Tt,nt,G,j),Z.add(Tt)}else jt(Lt,nt,G,j),Z.add(Lt)}),T=y.pop(),O!==null&&O.renderEnd(),Z},this.compileAsync=function(b,G,nt=null){let Z=this.compile(b,G,nt);return new Promise(j=>{function Lt(){if(Z.forEach(function(zt){let D=qt.get(zt).currentProgram;(D===void 0||D.isReady())&&Z.delete(zt)}),Z.size===0){j(b);return}setTimeout(Lt,10)}me.get("KHR_parallel_shader_compile")!==null?Lt():setTimeout(Lt,10)})};let ae=null;function Te(b){ae&&ae(b)}function Ge(){ie.stop()}function He(){ie.start()}let ie=new Hd;ie.setAnimationLoop(Te),typeof self<"u"&&ie.setContext(self),this.setAnimationLoop=function(b){ae=b,dt.setAnimationLoop(b),b===null?ie.stop():ie.start()},dt.addEventListener("sessionstart",Ge),dt.addEventListener("sessionend",He),this.render=function(b,G){if(G!==void 0&&G.isCamera!==!0){se("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(C===!0)return;O!==null&&O.renderStart(b,G);let nt=dt.enabled===!0&&dt.isPresenting===!0,Z=E!==null&&(q===null||nt)&&E.begin(A,q);if(b.matrixWorldAutoUpdate===!0&&b.updateMatrixWorld(),G.parent===null&&G.matrixWorldAutoUpdate===!0&&G.updateMatrixWorld(),dt.enabled===!0&&dt.isPresenting===!0&&(E===null||E.isCompositing()===!1)&&(dt.cameraAutoUpdate===!0&&dt.updateCamera(G),G=dt.getCamera()),b.isScene===!0&&b.onBeforeRender(A,b,G,q),T=rt.get(b,y.length),T.init(G),T.state.textureUnits=kt.getTextureUnits(),y.push(T),wt.multiplyMatrices(G.projectionMatrix,G.matrixWorldInverse),G.isArrayCamera?_t.setFromArrayCamera(G):ut.setFromProjectionMatrix(wt,Nn,G.reversedDepth),Nt=this.localClippingEnabled,mt=V.init(this.clippingPlanes,Nt),R=ft.get(b,p.length),R.init(),p.push(R),this.info.render.frame++,dt.enabled===!0&&dt.isPresenting===!0){let zt=A.xr.getDepthSensingMesh();zt!==null&&Ze(zt,G,-1/0,A.sortObjects)}Ze(b,G,0,A.sortObjects),R.finish(),O!==null&&O.updateLights(T.state.lightsArray),A.sortObjects===!0&&R.sort(Yt,ye),Ot=dt.enabled===!1||dt.isPresenting===!1||dt.hasDepthSensing()===!1,Ot&&B.addToRenderList(R,b),this.info.autoReset===!0&&this.info.reset(),mt===!0&&V.beginShadows();let j=T.state.shadowsArray;if(xt.render(j,b,G),mt===!0&&V.endShadows(),(Z&&E.hasRenderPass())===!1){let zt=R.opaque,Tt=R.transmissive;if(T.setupLights(),G.isArrayCamera){let D=G.cameras;if(Tt.length>0)for(let z=0,W=D.length;z<W;z++){let Q=D[z];Ar(zt,Tt,b,Q)}Ot&&B.render(b);for(let z=0,W=D.length;z<W;z++){let Q=D[z];rs(R,b,Q,Q.viewport)}}else Tt.length>0&&Ar(zt,Tt,b,G),Ot&&B.render(b),rs(R,b,G)}q!==null&&L===0&&(kt.updateMultisampleRenderTarget(q),kt.updateRenderTargetMipmap(q)),Z&&E.end(A),b.isScene===!0&&b.onAfterRender(A,b,G),yt.resetDefaultState(),X=-1,tt=null,y.pop(),y.length>0?(T=y[y.length-1],kt.setTextureUnits(T.state.textureUnits),mt===!0&&V.setGlobalState(A.clippingPlanes,T.state.camera)):T=null,p.pop(),p.length>0?R=p[p.length-1]:R=null,O!==null&&O.renderEnd()};function Ze(b,G,nt,Z){if(b.visible===!1)return;if(b.layers.test(G.layers)){if(b.isGroup)nt=b.renderOrder;else if(b.isLOD)b.autoUpdate===!0&&b.update(G);else if(b.isLight)T.pushLight(b),b.castShadow&&T.pushShadow(b);else if(b.isSprite){let zt=G.isArrayCamera?_t:ut;if(!b.frustumCulled||b.intersectsFrustum(zt)){Z&&Bt.setFromMatrixPosition(b.matrixWorld).applyMatrix4(wt);let Tt=pt.update(b),D=b.material;D.visible&&R.push(b,Tt,D,nt,Bt.z,null,G)}}else if(b.isMesh||b.isLine||b.isPoints){let zt=G.isArrayCamera?_t:ut;if(!b.frustumCulled||b.intersectsFrustum(zt)){let Tt=pt.update(b),D=b.material;if(Z&&(b.boundingSphere!==void 0?(b.boundingSphere===null&&b.computeBoundingSphere(),Bt.copy(b.boundingSphere.center)):(Tt.boundingSphere===null&&Tt.computeBoundingSphere(),Bt.copy(Tt.boundingSphere.center)),Bt.applyMatrix4(b.matrixWorld).applyMatrix4(wt)),Array.isArray(D)){let z=Tt.groups;for(let W=0,Q=z.length;W<Q;W++){let it=z[W],ct=D[it.materialIndex];ct&&ct.visible&&R.push(b,Tt,ct,nt,Bt.z,it,G)}}else D.visible&&R.push(b,Tt,D,nt,Bt.z,null,G)}}}let Lt=b.children;for(let zt=0,Tt=Lt.length;zt<Tt;zt++)Ze(Lt[zt],G,nt,Z)}function rs(b,G,nt,Z){let{opaque:j,transmissive:Lt,transparent:zt}=b;T.setupLightsView(nt),mt===!0&&V.setGlobalState(A.clippingPlanes,nt),Z&&It.viewport(ht.copy(Z)),j.length>0&&os(j,G,nt),Lt.length>0&&os(Lt,G,nt),zt.length>0&&os(zt,G,nt),It.buffers.depth.setTest(!0),It.buffers.depth.setMask(!0),It.buffers.color.setMask(!0),It.setPolygonOffset(!1)}function Ar(b,G,nt,Z){if((nt.isScene===!0?nt.overrideMaterial:null)!==null)return;if(T.state.transmissionRenderTarget[Z.id]===void 0){let it=me.has("EXT_color_buffer_half_float")||me.has("EXT_color_buffer_float");T.state.transmissionRenderTarget[Z.id]=new wn(1,1,{generateMipmaps:!0,type:it?qn:_n,minFilter:Ti,samples:Math.max(4,be.samples),stencilBuffer:r,resolveDepthBuffer:!1,resolveStencilBuffer:!1,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,colorSpace:ve.workingColorSpace})}let Lt=T.state.transmissionRenderTarget[Z.id],zt=Z.viewport||ht;Lt.setSize(zt.z*A.transmissionResolutionScale,zt.w*A.transmissionResolutionScale);let Tt=A.getRenderTarget(),D=A.getActiveCubeFace(),z=A.getActiveMipmapLevel();A.setRenderTarget(Lt),A.getClearColor(J),Pt=A.getClearAlpha(),Pt<1&&A.setClearColor(16777215,.5),A.clear(),Ot&&B.render(nt);let W=A.toneMapping;A.toneMapping=si;let Q=Z.viewport;if(Z.viewport!==void 0&&(Z.viewport=void 0),T.setupLightsView(Z),mt===!0&&V.setGlobalState(A.clippingPlanes,Z),os(b,nt,Z),kt.updateMultisampleRenderTarget(Lt),kt.updateRenderTargetMipmap(Lt),me.has("WEBGL_multisampled_render_to_texture")===!1){let it=!1;for(let ct=0,Ct=G.length;ct<Ct;ct++){let Gt=G[ct],{object:Xt,geometry:Qt,material:At,group:re}=Gt;if(At.side===gn&&Xt.layers.test(Z.layers)){let te=At.side;At.side=nn,At.needsUpdate=!0,Rr(Xt,nt,Z,Qt,At,re),At.side=te,At.needsUpdate=!0,it=!0}}it===!0&&(kt.updateMultisampleRenderTarget(Lt),kt.updateRenderTargetMipmap(Lt))}A.setRenderTarget(Tt,D,z),A.setClearColor(J,Pt),Q!==void 0&&(Z.viewport=Q),A.toneMapping=W}function os(b,G,nt){let Z=G.isScene===!0?G.overrideMaterial:null;for(let j=0,Lt=b.length;j<Lt;j++){let zt=b[j],{object:Tt,geometry:D,group:z}=zt,W=zt.material;W.allowOverride===!0&&Z!==null&&(W=Z),Tt.layers.test(nt.layers)&&Rr(Tt,G,nt,D,W,z)}}function Rr(b,G,nt,Z,j,Lt){O!==null&&j.isNodeMaterial&&O.setObject(b,j),b.onBeforeRender(A,G,nt,Z,j,Lt),b.modelViewMatrix.multiplyMatrices(nt.matrixWorldInverse,b.matrixWorld),b.normalMatrix.getNormalMatrix(b.modelViewMatrix),j.onBeforeRender(A,G,nt,Z,b,Lt),j.transparent===!0&&j.side===gn&&j.forceSinglePass===!1?(j.side=nn,j.needsUpdate=!0,A.renderBufferDirect(nt,G,Z,j,b,Lt),j.side=Ki,j.needsUpdate=!0,A.renderBufferDirect(nt,G,Z,j,b,Lt),j.side=gn):A.renderBufferDirect(nt,G,Z,j,b,Lt),b.onAfterRender(A,G,nt,Z,j,Lt)}function jo(b){let G=0;for(let nt of b)nt.texture!==null&&G++;return G}function Di(b,G,nt){G.isScene!==!0&&(G=le);let Z=qt.get(b),j=T.state.lights,Lt=T.state.shadowsArray,zt=j.state.version,Tt=lt.getParameters(b,j.state,Lt,G,nt,T.state.lightProbeGridArray),D=lt.getProgramCacheKey(Tt),z=Z.programs;Z.environment=b.isMeshStandardMaterial||b.isMeshLambertMaterial||b.isMeshPhongMaterial?G.environment:null,Z.fog=G.fog;let W=b.isMeshStandardMaterial||b.isMeshLambertMaterial&&!b.envMap||b.isMeshPhongMaterial&&!b.envMap;Z.envMap=P.get(b.envMap||Z.environment,W),Z.envMapRotation=Z.environment!==null&&b.envMap===null?G.environmentRotation:b.envMapRotation,z===void 0&&(b.addEventListener("dispose",$),z=new Map,Z.programs=z,Z.programVariants=new Map);let Q=z.get(D);if(Q!==void 0){if(Z.currentProgram===Q&&Z.lightsStateVersion===zt)return as(b,Tt),Q}else Tt.uniforms=lt.getUniforms(b),O!==null&&b.isNodeMaterial&&O.build(b,nt,Tt),b.onBeforeCompile(Tt,A),Q=lt.acquireProgram(Tt,D),z.set(D,Q),Z.uniforms=Tt.uniforms;let it=Z.uniforms;return(!b.isShaderMaterial&&!b.isRawShaderMaterial||b.clipping===!0)&&(it.clippingPlanes=V.uniform),as(b,Tt),Z.needsLights=ls(b),Z.lightsStateVersion=zt,Z.needsLights&&(it.ambientLightColor.value=j.state.ambient,it.lightProbe.value=j.state.probe,it.sunLights.value=j.state.sun,it.sunLightShadows.value=j.state.sunShadow,it.directionalLights.value=j.state.directional,it.directionalLightShadows.value=j.state.directionalShadow,it.spotLights.value=j.state.spot,it.spotLightShadows.value=j.state.spotShadow,it.rectAreaLights.value=j.state.rectArea,it.ltc_1.value=j.state.rectAreaLTC1,it.ltc_2.value=j.state.rectAreaLTC2,it.pointLights.value=j.state.point,it.pointLightShadows.value=j.state.pointShadow,it.hemisphereLights.value=j.state.hemi,it.sunShadowMatrix.value=j.state.sunShadowMatrix,it.sunShadowCascade.value=j.state.sunShadowCascade,it.directionalShadowMatrix.value=j.state.directionalShadowMatrix,it.spotLightMatrix.value=j.state.spotLightMatrix,it.spotLightMap.value=j.state.spotLightMap,it.pointShadowMatrix.value=j.state.pointShadowMatrix),Z.numLightProbeGrids=jo(T.state.lightProbeGridArray),Z.currentProgram=Q,Z.uniformsList=null,Q}function Dc(b,G,nt,Z,j){let Lt=qt.get(b),zt=Lt.currentProgram.id+","+Z+","+j,Tt=Lt.programVariants.get(zt);return Tt===void 0?(Tt=Di(b,G,nt),Lt.programVariants.set(zt,Tt)):(Lt.currentProgram=Tt,Lt.uniformsList=null,Lt.outputColorSpace=Z,Lt.toneMapping=j),Tt}function yn(b){if(b.uniformsList===null){let G=b.currentProgram.getUniforms();b.uniformsList=gr.seqWithValue(G.seq,b.uniforms)}return b.uniformsList}function as(b,G){let nt=qt.get(b);nt.outputColorSpace=G.outputColorSpace,nt.batching=G.batching,nt.batchingColor=G.batchingColor,nt.instancing=G.instancing,nt.instancingColor=G.instancingColor,nt.instancingMorph=G.instancingMorph,nt.skinning=G.skinning,nt.morphTargets=G.morphTargets,nt.morphNormals=G.morphNormals,nt.morphColors=G.morphColors,nt.morphTargetsCount=G.morphTargetsCount,nt.numClippingPlanes=G.numClippingPlanes,nt.numIntersection=G.numClipIntersection,nt.vertexAlphas=G.vertexAlphas,nt.vertexTangents=G.vertexTangents,nt.toneMapping=G.toneMapping}function ta(b,G,nt,Z,j){G.isScene!==!0&&(G=le),kt.resetTextureUnits();let Lt=G.fog,zt=Z.isMeshStandardMaterial||Z.isMeshLambertMaterial||Z.isMeshPhongMaterial?G.environment:null,Tt=q===null?A.outputColorSpace:q.isXRRenderTarget===!0?q.texture.colorSpace:ve.workingColorSpace,D=Z.isMeshStandardMaterial||Z.isMeshLambertMaterial&&!Z.envMap||Z.isMeshPhongMaterial&&!Z.envMap,z=P.get(Z.envMap||zt,D),W=Z.vertexColors===!0&&!!nt.attributes.color&&nt.attributes.color.itemSize===4,Q=!!nt.attributes.tangent&&(!!Z.normalMap||Z.anisotropy>0),it=!!nt.morphAttributes.position,ct=!!nt.morphAttributes.normal,Ct=!!nt.morphAttributes.color,Gt=si;Z.toneMapped&&(q===null||q.isXRRenderTarget===!0)&&(Gt=A.toneMapping);let Xt=nt.morphAttributes.position||nt.morphAttributes.normal||nt.morphAttributes.color,Qt=Xt!==void 0?Xt.length:0,At=qt.get(Z),re=T.state.lights;if(mt===!0&&(Nt===!0||b!==tt)){let Oe=b===tt&&Z.id===X;V.setState(Z,b,Oe)}let te=!1,Ne=!1;Z.version===At.__version?At.needsLights&&At.lightsStateVersion!==re.state.version||j.isBatchedMesh&&At.batching===!1||!j.isBatchedMesh&&At.batching===!0||j.isBatchedMesh&&At.batchingColor===!0&&j._colorsTexture===null||j.isBatchedMesh&&At.batchingColor===!1&&j._colorsTexture!==null||j.isInstancedMesh&&At.instancing===!1||!j.isInstancedMesh&&At.instancing===!0||j.isSkinnedMesh&&At.skinning===!1||!j.isSkinnedMesh&&At.skinning===!0||j.isInstancedMesh&&At.instancingColor===!0&&j.instanceColor===null||j.isInstancedMesh&&At.instancingColor===!1&&j.instanceColor!==null||j.isInstancedMesh&&At.instancingMorph===!0&&j.morphTexture===null||j.isInstancedMesh&&At.instancingMorph===!1&&j.morphTexture!==null||At.envMap!==z||Z.fog===!0&&At.fog!==Lt||At.numClippingPlanes!==void 0&&(At.numClippingPlanes!==V.numPlanes||At.numIntersection!==V.numIntersection)||At.vertexAlphas!==W||At.vertexTangents!==Q||At.morphTargets!==it||At.morphNormals!==ct||At.morphColors!==Ct||At.morphTargetsCount!==Qt||At.numLightProbeGrids!==jo(T.state.lightProbeGridArray)?te=!0:(At.outputColorSpace!==Tt||At.toneMapping!==Gt)&&(Ne=!0):(te=!0,At.__version=Z.version);let Ce=At.currentProgram;(te===!0||Ne===!0)&&(Ce=Ne===!0?Dc(Z,G,j,Tt,Gt):Di(Z,G,j),O&&Z.isNodeMaterial&&O.onUpdateProgram(Z,Ce,At));let Ln=!1,un=!1,vn=!1,Ee=Ce.getUniforms(),tn=At.uniforms;if(It.useProgram(Ce.program)&&(Ln=!0,un=!0,vn=!0),Z.id!==X&&(X=Z.id,un=!0),Ln||tt!==b){It.buffers.depth.getReversed()&&b.reversedDepth!==!0&&(b._reversedDepth=!0,b.updateProjectionMatrix()),Ee.setValue(k,"projectionMatrix",b.projectionMatrix),Ee.setValue(k,"viewMatrix",b.matrixWorldInverse);let Je=Ee.map.cameraPosition;Je!==void 0&&Je.setValue(k,ne.setFromMatrixPosition(b.matrixWorld)),be.logarithmicDepthBuffer&&Ee.setValue(k,"logDepthBufFC",2/(Math.log(b.far+1)/Math.LN2)),(Z.isMeshPhongMaterial||Z.isMeshToonMaterial||Z.isMeshLambertMaterial||Z.isMeshBasicMaterial||Z.isMeshStandardMaterial||Z.isShaderMaterial)&&Ee.setValue(k,"isOrthographic",b.isOrthographicCamera===!0),tt!==b&&(tt=b,un=!0,vn=!0)}if(At.needsLights&&(re.state.sunShadowMap.length>0&&Ee.setValue(k,"sunShadowMap",re.state.sunShadowMap,kt),re.state.directionalShadowMap.length>0&&Ee.setValue(k,"directionalShadowMap",re.state.directionalShadowMap,kt),re.state.spotShadowMap.length>0&&Ee.setValue(k,"spotShadowMap",re.state.spotShadowMap,kt),re.state.pointShadowMap.length>0&&Ee.setValue(k,"pointShadowMap",re.state.pointShadowMap,kt)),j.isSkinnedMesh){Ee.setOptional(k,j,"bindMatrix"),Ee.setOptional(k,j,"bindMatrixInverse");let Oe=j.skeleton;Oe&&(Oe.boneTexture===null&&Oe.computeBoneTexture(),Ee.setValue(k,"boneTexture",Oe.boneTexture,kt))}j.isBatchedMesh&&(Ee.setOptional(k,j,"batchingTexture"),Ee.setValue(k,"batchingTexture",j._matricesTexture,kt),Ee.setOptional(k,j,"batchingIdTexture"),Ee.setValue(k,"batchingIdTexture",j._indirectTexture,kt),Ee.setOptional(k,j,"batchingColorTexture"),j._colorsTexture!==null&&Ee.setValue(k,"batchingColorTexture",j._colorsTexture,kt));let kn=nt.morphAttributes;if((kn.position!==void 0||kn.normal!==void 0||kn.color!==void 0)&&ot.update(j,nt,Ce),(un||At.receiveShadow!==j.receiveShadow)&&(At.receiveShadow=j.receiveShadow,Ee.setValue(k,"receiveShadow",j.receiveShadow)),(Z.isMeshStandardMaterial||Z.isMeshLambertMaterial||Z.isMeshPhongMaterial)&&Z.envMap===null&&G.environment!==null&&(tn.envMapIntensity.value=G.environmentIntensity),tn.dfgLUT!==void 0&&(tn.dfgLUT.value=Zy()),un){if(Ee.setValue(k,"toneMappingExposure",A.toneMappingExposure),At.needsLights&&Bs(tn,vn),Lt&&Z.fog===!0&&Et.refreshFogUniforms(tn,Lt),Et.refreshMaterialUniforms(tn,Z,Rt,Ht,T.state.transmissionRenderTarget[b.id]),At.needsLights&&At.numLightProbeGrids>0){let Oe=v,Je=0;for(let ci of T.state.lightProbeGridArray)ci.texture!==null&&(Oe.textures[Je]=ci.texture,Oe.min[Je]=ci.boundingBox.min,Oe.max[Je]=ci.boundingBox.max,Oe.resolution[Je]=ci.resolution,Je++);for(let ci in Oe)Oe[ci].length=Je;tn.probesSH.value=Oe.textures,tn.probesMin.value=Oe.min,tn.probesMax.value=Oe.max,tn.probesResolution.value=Oe.resolution}gr.upload(k,yn(At),tn,kt)}if(Z.isShaderMaterial&&Z.uniformsNeedUpdate===!0&&(gr.upload(k,yn(At),tn,kt),Z.uniformsNeedUpdate=!1),Z.isSpriteMaterial&&Ee.setValue(k,"center",j.center),Ee.setValue(k,"modelViewMatrix",j.modelViewMatrix),Ee.setValue(k,"normalMatrix",j.normalMatrix),Ee.setValue(k,"modelMatrix",j.matrixWorld),Z.uniformsGroups!==void 0){let Oe=Z.uniformsGroups;for(let Je=0,ci=Oe.length;Je<ci;Je++){let Uu=Oe[Je];Vt.update(Uu,Ce),Vt.bind(Uu,Ce)}}return Ce}function Bs(b,G){b.ambientLightColor.needsUpdate=G,b.lightProbe.needsUpdate=G,b.sunLights.needsUpdate=G,b.sunLightShadows.needsUpdate=G,b.directionalLights.needsUpdate=G,b.directionalLightShadows.needsUpdate=G,b.pointLights.needsUpdate=G,b.pointLightShadows.needsUpdate=G,b.spotLights.needsUpdate=G,b.spotLightShadows.needsUpdate=G,b.rectAreaLights.needsUpdate=G,b.hemisphereLights.needsUpdate=G}function ls(b){return b.isMeshLambertMaterial||b.isMeshToonMaterial||b.isMeshPhongMaterial||b.isMeshStandardMaterial||b.isShadowMaterial||b.isShaderMaterial&&b.lights===!0}this.getActiveCubeFace=function(){return F},this.getActiveMipmapLevel=function(){return L},this.getRenderTarget=function(){return q},this.setRenderTargetTextures=function(b,G,nt){let Z=qt.get(b);Z.__autoAllocateDepthBuffer=b.resolveDepthBuffer===!1,Z.__autoAllocateDepthBuffer===!1&&(Z.__useRenderToTexture=!1),qt.get(b.texture).__webglTexture=G,qt.get(b.depthTexture).__webglTexture=Z.__autoAllocateDepthBuffer?void 0:nt,Z.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(b,G){let nt=qt.get(b);nt.__webglFramebuffer=G,nt.__useDefaultFramebuffer=G===void 0},this.setRenderTarget=function(b,G=0,nt=0){q=b,F=G,L=nt;let Z=null,j=!1,Lt=!1;if(b){let Tt=qt.get(b);if(Tt.__useDefaultFramebuffer!==void 0){It.bindFramebuffer(k.FRAMEBUFFER,Tt.__webglFramebuffer),ht.copy(b.viewport),St.copy(b.scissor),Ft=b.scissorTest,It.viewport(ht),It.scissor(St),It.setScissorTest(Ft),X=-1;return}else if(Tt.__webglFramebuffer===void 0)kt.setupRenderTarget(b);else if(Tt.__hasExternalTextures)kt.rebindTextures(b,qt.get(b.texture).__webglTexture,qt.get(b.depthTexture).__webglTexture);else if(b.depthBuffer){let W=b.depthTexture;if(Tt.__boundDepthTexture!==W){if(W!==null&&qt.has(W)&&(b.width!==W.image.width||b.height!==W.image.height))throw new Error("THREE.WebGLRenderer: Attached DepthTexture is initialized to the incorrect size.");kt.setupDepthRenderbuffer(b)}}let D=b.texture;(D.isData3DTexture||D.isDataArrayTexture||D.isCompressedArrayTexture)&&(Lt=!0);let z=qt.get(b).__webglFramebuffer;b.isWebGLCubeRenderTarget?(Array.isArray(z[G])?Z=z[G][nt]:Z=z[G],j=!0):b.samples>0&&kt.useMultisampledRTT(b)===!1?Z=qt.get(b).__webglMultisampledFramebuffer:Array.isArray(z)?Z=z[nt]:Z=z,ht.copy(b.viewport),St.copy(b.scissor),Ft=b.scissorTest}else ht.copy(Jt).multiplyScalar(Rt).floor(),St.copy(oe).multiplyScalar(Rt).floor(),Ft=pe;if(nt!==0&&(Z=H),It.bindFramebuffer(k.FRAMEBUFFER,Z)&&It.drawBuffers(b,Z),It.viewport(ht),It.scissor(St),It.setScissorTest(Ft),j){let Tt=qt.get(b.texture);k.framebufferTexture2D(k.FRAMEBUFFER,k.COLOR_ATTACHMENT0,k.TEXTURE_CUBE_MAP_POSITIVE_X+G,Tt.__webglTexture,nt)}else if(Lt){let Tt=G;for(let D=0;D<b.textures.length;D++){let z=qt.get(b.textures[D]);k.framebufferTextureLayer(k.FRAMEBUFFER,k.COLOR_ATTACHMENT0+D,z.__webglTexture,nt,Tt)}}else if(b!==null&&nt!==0){let Tt=qt.get(b.texture);k.framebufferTexture2D(k.FRAMEBUFFER,k.COLOR_ATTACHMENT0,k.TEXTURE_2D,Tt.__webglTexture,nt)}X=-1};function ks(b){let G=qt.get(b);return(G.__readFormat!==b.format||G.__readType!==b.type)&&(G.__readFormat=b.format,G.__readType=b.type,G.__formatReadable=be.textureFormatReadable(b.format),G.__typeReadable=be.textureTypeReadable(b.type)),G}this.readRenderTargetPixels=function(b,G,nt,Z,j,Lt,zt,Tt=0){if(!(b&&b.isWebGLRenderTarget)){se("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let D=qt.get(b).__webglFramebuffer;if(b.isWebGLCubeRenderTarget&&zt!==void 0&&(D=D[zt],Array.isArray(D)&&(D=D[0])),D){It.bindFramebuffer(k.FRAMEBUFFER,D);try{let z=b.textures[Tt],W=z.format,Q=z.type;b.textures.length>1&&k.readBuffer(k.COLOR_ATTACHMENT0+Tt);let it=ks(z);if(it.__formatReadable===!1){se("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(it.__typeReadable===!1){se("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}G>=0&&G<=b.width-Z&&nt>=0&&nt<=b.height-j&&k.readPixels(G,nt,Z,j,vt.convert(W),vt.convert(Q),Lt)}finally{let z=q!==null?qt.get(q).__webglFramebuffer:null;It.bindFramebuffer(k.FRAMEBUFFER,z)}}},this.readRenderTargetPixelsAsync=async function(b,G,nt,Z,j,Lt,zt,Tt=0){if(!(b&&b.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let D=qt.get(b).__webglFramebuffer;if(b.isWebGLCubeRenderTarget&&zt!==void 0&&(D=D[zt],Array.isArray(D)&&(D=D[0])),D)if(G>=0&&G<=b.width-Z&&nt>=0&&nt<=b.height-j){It.bindFramebuffer(k.FRAMEBUFFER,D);let z=b.textures[Tt],W=z.format,Q=z.type;b.textures.length>1&&k.readBuffer(k.COLOR_ATTACHMENT0+Tt);let it=ks(z);if(it.__formatReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(it.__typeReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let ct=k.createBuffer();k.bindBuffer(k.PIXEL_PACK_BUFFER,ct),k.bufferData(k.PIXEL_PACK_BUFFER,Lt.byteLength,k.STREAM_READ),k.readPixels(G,nt,Z,j,vt.convert(W),vt.convert(Q),0),k.bindBuffer(k.PIXEL_PACK_BUFFER,null);let Ct=q!==null?qt.get(q).__webglFramebuffer:null;It.bindFramebuffer(k.FRAMEBUFFER,Ct);let Gt=k.fenceSync(k.SYNC_GPU_COMMANDS_COMPLETE,0);return k.flush(),await cd(k,Gt,4),k.bindBuffer(k.PIXEL_PACK_BUFFER,ct),k.getBufferSubData(k.PIXEL_PACK_BUFFER,0,Lt),k.bindBuffer(k.PIXEL_PACK_BUFFER,null),k.deleteBuffer(ct),k.deleteSync(Gt),Lt}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")},this.copyFramebufferToTexture=function(b,G=null,nt=0){let Z=Math.pow(2,-nt),j=Math.floor(b.image.width*Z),Lt=Math.floor(b.image.height*Z),zt=G!==null?G.x:0,Tt=G!==null?G.y:0;kt.setTexture2D(b,0),k.copyTexSubImage2D(k.TEXTURE_2D,nt,0,0,zt,Tt,j,Lt),It.unbindTexture()},this.copyTextureToTexture=function(b,G,nt=null,Z=null,j=0,Lt=0){let zt,Tt,D,z,W,Q,it,ct,Ct,Gt=b.isCompressedTexture?b.mipmaps[Lt]:b.image;if(nt!==null)zt=nt.max.x-nt.min.x,Tt=nt.max.y-nt.min.y,D=nt.isBox3?nt.max.z-nt.min.z:1,z=nt.min.x,W=nt.min.y,Q=nt.isBox3?nt.min.z:0;else{let Ee=Math.pow(2,-j);zt=Math.floor(Gt.width*Ee),Tt=Math.floor(Gt.height*Ee),b.isDataArrayTexture?D=Gt.depth:b.isData3DTexture?D=Math.floor(Gt.depth*Ee):D=1,z=0,W=0,Q=0}Z!==null?(it=Z.x,ct=Z.y,Ct=Z.z):(it=0,ct=0,Ct=0);let Xt=vt.convert(G.format),Qt=vt.convert(G.type),At;G.isData3DTexture?(kt.setTexture3D(G,0),At=k.TEXTURE_3D):G.isDataArrayTexture||G.isCompressedArrayTexture?(kt.setTexture2DArray(G,0),At=k.TEXTURE_2D_ARRAY):(kt.setTexture2D(G,0),At=k.TEXTURE_2D),It.activeTexture(k.TEXTURE0),It.pixelStorei(k.UNPACK_FLIP_Y_WEBGL,G.flipY),It.pixelStorei(k.UNPACK_PREMULTIPLY_ALPHA_WEBGL,G.premultiplyAlpha),It.pixelStorei(k.UNPACK_ALIGNMENT,G.unpackAlignment);let re=It.getParameter(k.UNPACK_ROW_LENGTH),te=It.getParameter(k.UNPACK_IMAGE_HEIGHT),Ne=It.getParameter(k.UNPACK_SKIP_PIXELS),Ce=It.getParameter(k.UNPACK_SKIP_ROWS),Ln=It.getParameter(k.UNPACK_SKIP_IMAGES);It.pixelStorei(k.UNPACK_ROW_LENGTH,Gt.width),It.pixelStorei(k.UNPACK_IMAGE_HEIGHT,Gt.height),It.pixelStorei(k.UNPACK_SKIP_PIXELS,z),It.pixelStorei(k.UNPACK_SKIP_ROWS,W),It.pixelStorei(k.UNPACK_SKIP_IMAGES,Q);let un=b.isDataArrayTexture||b.isData3DTexture,vn=G.isDataArrayTexture||G.isData3DTexture;if(b.isDepthTexture){let Ee=qt.get(b),tn=qt.get(G),kn=qt.get(Ee.__renderTarget),Oe=qt.get(tn.__renderTarget);It.bindFramebuffer(k.READ_FRAMEBUFFER,kn.__webglFramebuffer),It.bindFramebuffer(k.DRAW_FRAMEBUFFER,Oe.__webglFramebuffer);for(let Je=0;Je<D;Je++)un&&(k.framebufferTextureLayer(k.READ_FRAMEBUFFER,k.COLOR_ATTACHMENT0,qt.get(b).__webglTexture,j,Q+Je),k.framebufferTextureLayer(k.DRAW_FRAMEBUFFER,k.COLOR_ATTACHMENT0,qt.get(G).__webglTexture,Lt,Ct+Je)),k.blitFramebuffer(z,W,z+zt,W+Tt,it,ct,it+zt,ct+Tt,k.DEPTH_BUFFER_BIT,k.NEAREST);It.bindFramebuffer(k.READ_FRAMEBUFFER,null),It.bindFramebuffer(k.DRAW_FRAMEBUFFER,null)}else if(j!==0||b.isRenderTargetTexture||qt.has(b)){let Ee=qt.get(b),tn=qt.get(G);It.bindFramebuffer(k.READ_FRAMEBUFFER,U),It.bindFramebuffer(k.DRAW_FRAMEBUFFER,N);for(let kn=0;kn<D;kn++)un?k.framebufferTextureLayer(k.READ_FRAMEBUFFER,k.COLOR_ATTACHMENT0,Ee.__webglTexture,j,Q+kn):k.framebufferTexture2D(k.READ_FRAMEBUFFER,k.COLOR_ATTACHMENT0,k.TEXTURE_2D,Ee.__webglTexture,j),vn?k.framebufferTextureLayer(k.DRAW_FRAMEBUFFER,k.COLOR_ATTACHMENT0,tn.__webglTexture,Lt,Ct+kn):k.framebufferTexture2D(k.DRAW_FRAMEBUFFER,k.COLOR_ATTACHMENT0,k.TEXTURE_2D,tn.__webglTexture,Lt),j!==0?k.blitFramebuffer(z,W,z+zt,W+Tt,it,ct,it+zt,ct+Tt,k.COLOR_BUFFER_BIT,k.NEAREST):vn?k.copyTexSubImage3D(At,Lt,it,ct,Ct+kn,z,W,zt,Tt):k.copyTexSubImage2D(At,Lt,it,ct,z,W,zt,Tt);It.bindFramebuffer(k.READ_FRAMEBUFFER,null),It.bindFramebuffer(k.DRAW_FRAMEBUFFER,null)}else vn?b.isDataTexture||b.isData3DTexture?k.texSubImage3D(At,Lt,it,ct,Ct,zt,Tt,D,Xt,Qt,Gt.data):G.isCompressedArrayTexture?k.compressedTexSubImage3D(At,Lt,it,ct,Ct,zt,Tt,D,Xt,Gt.data):k.texSubImage3D(At,Lt,it,ct,Ct,zt,Tt,D,Xt,Qt,Gt):b.isDataTexture?k.texSubImage2D(k.TEXTURE_2D,Lt,it,ct,zt,Tt,Xt,Qt,Gt.data):b.isCompressedTexture?k.compressedTexSubImage2D(k.TEXTURE_2D,Lt,it,ct,Gt.width,Gt.height,Xt,Gt.data):k.texSubImage2D(k.TEXTURE_2D,Lt,it,ct,zt,Tt,Xt,Qt,Gt);It.pixelStorei(k.UNPACK_ROW_LENGTH,re),It.pixelStorei(k.UNPACK_IMAGE_HEIGHT,te),It.pixelStorei(k.UNPACK_SKIP_PIXELS,Ne),It.pixelStorei(k.UNPACK_SKIP_ROWS,Ce),It.pixelStorei(k.UNPACK_SKIP_IMAGES,Ln),Lt===0&&G.generateMipmaps===!0&&G.mipmapsAutoUpdate===!0&&k.generateMipmap(At),It.unbindTexture()},this.initRenderTarget=function(b){qt.get(b).__webglFramebuffer===void 0&&kt.setupRenderTarget(b)},this.initTexture=function(b){b.isCubeTexture?kt.setTextureCube(b,0):b.isData3DTexture?kt.setTexture3D(b,0):b.isDataArrayTexture||b.isCompressedArrayTexture?kt.setTexture2DArray(b,0):kt.setTexture2D(b,0),It.unbindTexture()},this.resetState=function(){F=0,L=0,q=null,It.reset(),yt.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Nn}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(t){this._outputColorSpace=t;let e=this.getContext();e.drawingBufferColorSpace=ve._getDrawingBufferColorSpace(t),e.unpackColorSpace=ve._getUnpackColorSpace()}};var ic=class extends Vi{constructor(){super(),this.name="RoomEnvironment",this.position.y=-3.5;let t=new Wn;t.deleteAttribute("uv");let e=new ii({side:nn}),i=new ii,s=new vo(16777215,900,28,2);s.position.set(.418,16.199,.3),this.add(s);let r=new Se(t,e);r.position.set(-.757,13.219,.717),r.scale.set(31.713,28.305,28.591),this.add(r);let o=new _s(t,i,6),a=new qe;a.position.set(-10.906,2.009,1.846),a.rotation.set(0,-.195,0),a.scale.set(2.328,7.905,4.651),a.updateMatrix(),o.setMatrixAt(0,a.matrix),a.position.set(-5.607,-.754,-.758),a.rotation.set(0,.994,0),a.scale.set(1.97,1.534,3.955),a.updateMatrix(),o.setMatrixAt(1,a.matrix),a.position.set(6.167,.857,7.803),a.rotation.set(0,.561,0),a.scale.set(3.927,6.285,3.687),a.updateMatrix(),o.setMatrixAt(2,a.matrix),a.position.set(-2.017,.018,6.124),a.rotation.set(0,.333,0),a.scale.set(2.002,4.566,2.064),a.updateMatrix(),o.setMatrixAt(3,a.matrix),a.position.set(2.291,-.756,-2.621),a.rotation.set(0,-.286,0),a.scale.set(1.546,1.552,1.496),a.updateMatrix(),o.setMatrixAt(4,a.matrix),a.position.set(-2.193,-.369,-5.547),a.rotation.set(0,.516,0),a.scale.set(3.875,3.487,2.986),a.updateMatrix(),o.setMatrixAt(5,a.matrix),this.add(o);let l=new Se(t,yr(50));l.position.set(-16.116,14.37,8.208),l.scale.set(.1,2.428,2.739),this.add(l);let c=new Se(t,yr(50));c.position.set(-16.109,18.021,-8.207),c.scale.set(.1,2.425,2.751),this.add(c);let h=new Se(t,yr(17));h.position.set(14.904,12.198,-1.832),h.scale.set(.15,4.265,6.331),this.add(h);let d=new Se(t,yr(43));d.position.set(-.462,8.89,14.52),d.scale.set(4.38,5.441,.088),this.add(d);let u=new Se(t,yr(20));u.position.set(3.235,11.486,-12.541),u.scale.set(2.5,2,.1),this.add(u);let f=new Se(t,yr(100));f.position.set(0,20,0),f.scale.set(1,.1,1),this.add(f)}dispose(){let t=new Set;this.traverse(e=>{e.isMesh&&(t.add(e.geometry),t.add(e.material))});for(let e of t)e.dispose()}};function yr(n){return new Ms({color:0,emissive:16777215,emissiveIntensity:n})}var ue=.028575,xn=1.27,An=.635;var Rn=-.635,Is=.635,Rs={ball:.95,rail:.8,slide:.2,roll:.01,spin:10.9,grip:.2,keep:.3},op=8.6,Qd=9.81,je=2*.028575,oc=je*je,sc=.028575*.028575,jd=1e-9,Cs=1/200,tp=526e6,ep=.163,Ky=.0365,rc=2e-6,np=6e-4,ac=.788010753606722,lc=.6156614753256583,ip=.2419218955996677,sp=.9702957262759965,Oo=.1159/Math.sqrt(2),Qy=.1286/2,cc=.105,rp=.09,pn=[],ap=.058,jy=Oo/Math.sqrt(2)-.0254-ap,lp=.055,tv=.005+lp;for(let n of[1,-1])for(let t of[-1,0,1])if(t){let e=-jy/Math.sqrt(2);pn.push({x:t*(1.27+e),y:n*(.635+e),r:ap})}else pn.push({x:0,y:n*(.635+tv),r:lp});var hc=[],ko=[];function Bo(n,t,e,i,s,r,o){let a=e-n,l=i-t,c=Math.sqrt(a*a+l*l);hc.push({ax:n,ay:t,tx:a/c,ty:l/c,l:c,nx:s,ny:r,nose:!!o})}for(let n of[1,-1]){let t=n*.635;for(let e of[1,-1]){let i=e*Qy,s=e*(1.27-Oo);Bo(i,t,s,t,0,-n,1),ko.push([i,t],[s,t]),Bo(i,t,i-e*rp*ip,t+n*rp*sp,-e*sp,-n*ip),Bo(s,t,s+e*cc*ac,t+n*cc*lc,e*lc,-n*ac)}}for(let n of[1,-1]){let t=n*1.27;Bo(t,-(.635-Oo),t,.635-Oo,-n,0,1);for(let e of[1,-1]){let i=e*(.635-Oo);ko.push([t,i]),Bo(t,i,t+n*cc*lc,i+e*cc*ac,-n*ac,e*lc)}}function cp(n=12e-5){let t=[],e=je+n,i=e*Math.sqrt(3)/2;for(let s=0;s<5;s++)for(let r=0;r<=s;r++)t.push([.635+s*i,(r-s/2)*e]);return t}var pu=[-.635-.12,0],ev=n=>n<0?-n:n,Ri=class n{constructor(t,e){this.n=16,this.t=0,this.steps=0,this.b=[];for(let s=0;s<16;s++)this.b.push(t[s]?{i:s,on:!0,x:t[s][0],y:t[s][1],vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1}:{i:s,on:!1,x:0,y:0,vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1});this.ev=[],this.first=null,this.crossed=!1,this.rail=!1,this.railed=0,this.pots=[],this.hits=0;let i=this.b[0];if(this.crossed=i.on&&i.x>-.635+jd,e&&i.on){let s=Math.sqrt(e.x*e.x+e.y*e.y)||1,r=e.x/s,o=e.y/s,a=e.v;i.vx=r*a,i.vy=o*a;let l=2.5*a/.028575;i.wy=r*l*e.b,i.wx=-o*l*e.b,i.wz=l*e.a,i.mv=!0}}get moving(){for(let t of this.b)if(t.on&&(t.vx!==0||t.vy!==0||t.wx!==0||t.wy!==0))return!0;return!1}energy(){let t=0;for(let e of this.b)e.on&&(t+=.5*(e.vx*e.vx+e.vy*e.vy)+.2*sc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz));return t}note(t,e){this.ev.push({k:t,t:this.t,...e})}friction(t,e){let i=t.vx-.028575*t.wy,s=t.vy+.028575*t.wx,r=Math.sqrt(i*i+s*s),o=Rs.slide*Qd*e,a=e;if(r>1e-7){let c=3.5*o,h=c>=r?1:c/r,d=2/7*h;t.vx-=d*i,t.vy-=d*s,t.wy+=d*2.5*i/.028575,t.wx-=d*2.5*s/.028575,a=c>=r?e*(1-r/c):0}if(a>0){let c=Math.sqrt(t.vx*t.vx+t.vy*t.vy),h=Rs.roll*Qd*a;if(c<=h)t.vx=t.vy=t.wx=t.wy=0;else{let d=1-h/c;t.vx*=d,t.vy*=d,t.wy=t.vx/.028575,t.wx=-t.vy/.028575}}let l=Rs.spin*e;t.wz=ev(t.wz)<=l?0:t.wz>0?t.wz-l:t.wz+l,t.vx===0&&t.vy===0&&t.wx===0&&t.wy===0&&t.wz===0&&(t.mv=!1)}static touch(t,e,i,s,r,o){let a=t*i+e*s;if(a>=-1e-10)return-1;let l=i*i+s*s,c=t*t+e*e-r;if(c<=0)return 0;let h=a*a-l*c;if(h<0)return-1;let d=c/(-a+Math.sqrt(h));return d<=o?d:-1}next(t){let e=t,i=null,s=this.b;for(let r=0;r<16;r++){let o=s[r];if(!o.on)continue;let a=o.vx!==0||o.vy!==0;for(let l=r+1;l<16;l++){let c=s[l];if(!c.on||!a&&c.vx===0&&c.vy===0)continue;let h=c.x-o.x,d=c.y-o.y,u=c.vx-o.vx,f=c.vy-o.vy,_=n.touch(h,d,u,f,oc,e);_>=0&&(_<e||!i)&&(e=_,i={k:"b",p:o,q:c})}if(a){for(let l=0;l<6;l++){let c=pn[l],h=o.x-c.x,d=o.y-c.y,u=n.touch(h,d,o.vx,o.vy,c.r*c.r,e);u>=0&&(u<e||!i)&&(e=u,i={k:"p",p:o,h:l})}if(o.x<1.27-je&&o.x>je-1.27&&o.y<.635-je&&o.y>je-.635){let l=o.x+o.vx*e,c=o.y+o.vy*e;if(l<1.27-je&&l>je-1.27&&c<.635-je&&c>je-.635)continue}for(let l of hc){let c=o.vx*l.nx+o.vy*l.ny;if(c>=0)continue;let h=o.x-l.ax,d=o.y-l.ay,u=h*l.nx+d*l.ny;if(u<-.028575)continue;let f=(u-.028575)/-c;if(f<0&&(f=0),f>e)continue;let _=(h+o.vx*f)*l.tx+(d+o.vy*f)*l.ty;_<0||_>l.l||(f<e||!i)&&(e=f,i={k:"c",p:o,nx:l.nx,ny:l.ny})}for(let l of ko){let c=o.x-l[0],h=o.y-l[1],d=n.touch(c,h,o.vx,o.vy,sc,e);d>=0&&(d<e||!i)&&(e=d,i={k:"c",p:o,c:l})}}}return i?[e,i]:null}advance(t){for(let e of this.b)e.on&&(e.x+=e.vx*t,e.y+=e.vy*t,e.i===0&&e.x>-.635+jd&&(this.crossed||(this.crossed=this.first===null)))}solve(t){let e=t.p;if(t.k==="p"){e.on=!1,e.mv=!1,this.pots.push({b:e.i,p:t.h}),this.note("pot",{b:e.i,p:t.h,v:Math.sqrt(e.vx*e.vx+e.vy*e.vy),x:e.x,y:e.y,vx:e.vx,vy:e.vy}),e.vx=e.vy=e.wx=e.wy=e.wz=0;return}if(t.k==="b"){let x=t.q;if((e.i===0||x.i===0)&&this.first===null&&(this.first=e.i===0?x.i:e.i,this.firstOk=this.crossed),this.sh<24&&this.shock(e,x))return;let w=x.x-e.x,v=x.y-e.y,R=Math.sqrt(w*w+v*v);w/=R,v/=R;let T=(x.vx-e.vx)*w+(x.vy-e.vy)*v;if(T>=0)return;let p=T>-.004?0:Rs.ball,y=-(1+p)*T/2;e.vx-=y*w,e.vy-=y*v,x.vx+=y*w,x.vy+=y*v,e.mv=x.mv=!0,this.hits++,T<-.01&&this.note("hit",{v:-T,x:e.x,y:e.y,a:e.i,b:x.i});return}let{nx:i,ny:s}=t;if(t.c){i=e.x-t.c[0],s=e.y-t.c[1];let x=Math.sqrt(i*i+s*s);i/=x,s/=x}let r=e.vx*i+e.vy*s;if(r>=0)return;let o=r>-.01?0:Rs.rail,a=-(1+o)*r,l=-s,c=i,h=.5*(e.vx*e.vx+e.vy*e.vy)+.2*sc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);e.vx+=a*i,e.vy+=a*s;let d=e.vx*l+e.vy*c-.028575*e.wz,u=-2/7*d,f=Rs.grip*a;u>f?u=f:u<-f&&(u=-f),e.vx+=u*l,e.vy+=u*c,e.wz-=2.5*u/.028575;let _=e.vx*i+e.vy*s,M=e.wx*i+e.wy*s,m=Rs.keep*_/.028575;e.wx=M*i+m*-s,e.wy=M*s+m*i;let g=.5*(e.vx*e.vx+e.vy*e.vy)+.2*sc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);if(g>h){let x=Math.sqrt(h/g);e.vx*=x,e.vy*=x,e.wx*=x,e.wy*=x,e.wz*=x}e.i&&(this.railed|=1<<e.i),this.first!==null&&(this.rail=!0),r<-.02&&this.note("rail",{v:-r,x:e.x,y:e.y,b:e.i})}shock(t,e){let i=[t,e],s=(je+np)*(je+np),r=[];for(let x=0;x<i.length;x++)for(let w of this.b)if(w.on&&!i.includes(w)){let v=w.x-i[x].x,R=w.y-i[x].y;v*v+R*R<s&&i.push(w)}if(i.length<3)return!1;this.sh++,i.sort((x,w)=>x.i-w.i);let o=i.length,a=i.map(x=>x.x),l=i.map(x=>x.y),c=i.map(x=>x.vx),h=i.map(x=>x.vy),d=Array(o).fill(0),u=Array(o).fill(0),f=0;for(let x=0;x<o;x++){f+=c[x]*c[x]+h[x]*h[x];for(let w=x+1;w<o;w++){let v=a[w]-a[x],R=l[w]-l[x];v*v+R*R<(je+.02)*(je+.02)&&r.push([x,w,0])}}let _=Ky*Math.sqrt(ep/2*tp),M=0;for(let x=0;x<4e3&&M<60;x++){let w=!1;for(let v=0;v<o;v++)d[v]=u[v]=0;for(let v of r){let[R,T]=v,p=a[T]-a[R],y=l[T]-l[R],E=p*p+y*y;if(E>=oc)continue;let A=Math.sqrt(E),C=je-A,O=p/A,H=y/A,U=(c[T]-c[R])*O+(h[T]-h[R])*H,N=Math.sqrt(C),F=tp*C*N-_*Math.sqrt(N)*U;F<0&&(F=0),(F>0||U<0)&&(w=!0),U<-v[2]&&(v[2]=-U),F/=ep,d[R]-=F*O,u[R]-=F*H,d[T]+=F*O,u[T]+=F*H}for(let v=0;v<o;v++)c[v]+=d[v]*rc,h[v]+=u[v]*rc,a[v]+=c[v]*rc,l[v]+=h[v]*rc;M=w?0:M+1}let m=0;for(let x=0;x<o;x++)m+=c[x]*c[x]+h[x]*h[x];let g=m>f?Math.sqrt(f/m):1;i.forEach((x,w)=>{let v=c[w]*g-x.vx,R=h[w]*g-x.vy;v*v+R*R>1e-12&&(x.vx=c[w]*g,x.vy=h[w]*g,x.mv=!0)});for(let[x,w,v]of r)if(v>.01){this.hits++;let R=i[x],T=i[w];this.note("hit",{v,x:R.x,y:R.y,a:R.i,b:T.i})}return!0}step(){for(let i of this.b)i.on&&i.mv&&this.friction(i,Cs);let t=Cs,e=0;for(this.sh=0;t>0;){let i=this.next(t);if(!i){this.advance(t),this.t+=t;break}if(this.advance(i[0]),this.t+=i[0],t-=i[0],this.solve(i[1]),++e>600){this.over=!0;for(let s of this.b)s.on&&(s.vx*=.5,s.vy*=.5);if(e>900)break}}this.relax(),this.steps++,this.t=this.steps*Cs}relax(){let t=this.b;for(let e=0;e<16;e++)for(let i=e+1;i<16;i++){let s=t[e],r=t[i];if(!s.on||!r.on||!s.mv&&!r.mv)continue;let o=r.x-s.x,a=r.y-s.y,l=o*o+a*a;if(l<oc&&l>0){let c=Math.sqrt(l),h=(je-c)/c*.5+1e-12;s.mv&&(s.x-=o*h,s.y-=a*h),r.mv&&(r.x+=o*h,r.y+=a*h)}}}run(t=12e3){for(;this.moving&&this.steps<t;)this.step();return this.result()}places(){return this.b.map(t=>t.on?[t.x,t.y]:null)}result(){let t=0;for(let e=1;e<16;e++)this.railed&1<<e&&t++;return{b:this.places(),first:this.first,ok:this.firstOk!==!1,rail:this.rail,railed:t,pots:this.pots.map(e=>[e.b,e.p]),off:[],steps:this.steps}}},uc=(n,t)=>new Ri(n,t).run();function Ps(n,t,e,i=0){for(let s=0;s<16;s++)if(s!==i&&n[s]){let r=n[s][0]-t,o=n[s][1]-e;if(r*r+o*o<oc+1e-7)return!1}return!0}function mu(n,t,e){return n>=-1.27+.028675&&n<=(e?-.635:1.27-.028675)&&t>=-.635+.028675&&t<=.635-.028675}function zo(n,t,e,i,s=0){let o=-1.241275,a=i?-.635:1.27-.028725,l=.635-.028725,c=_=>_<o?o:_>a?a:_,h=_=>_<-l?-l:_>l?l:_;if(t=c(t),e=h(e),Ps(n,t,e,s))return[t,e];let d=null,u=1e9,f=je+2e-4;for(let _=1;_<60&&!d;_++)for(let M=0;M<24;M++){let m=M/6|0,g=M%6/3-1,x=_*.006,w=c(t+x*(m===0?1:m===1?-g:m===2?-1:g)),v=h(e+x*(m===0?g:m===1?1:m===2?-g:-1)),R=(w-t)*(w-t)+(v-e)*(v-e);R<u&&Ps(n,w,v,s)&&(u=R,d=[w,v])}return d??[t,e]}function hp(n,t){for(let e=0;e<400;e++){let i=.635+e*.002;if(i>1.27-.028575-1e-4)break;if(Ps(n,i,0,t))return[i,0]}for(let e=1;e<600;e++){let i=.635-e*.002;if(Ps(n,i,0,t))return[i,0]}return[.635,0]}var sv=["#f6f1e4","#f4c021","#1d4fb8","#d0281f","#5a2a8c","#ee7416","#0f7a45","#7d1a24","#15161a"],dc=n=>sv[n>8?n-8:n],rv=[.0262,.0205,.022],ov=[.0198,.0185,.0163],gu=.145,vr=.045,Mr=.046,up=.0363,We=1.27+gu,Xe=.635+gu,Ae=(n,t,e=0)=>new Y(n,e,-t),Ho=(n,t)=>{let e=document.createElement("canvas");return e.width=n,e.height=t,[e,e.getContext("2d")]};function fc(n,t=0,e=0){let i=new xs(n);return i.colorSpace=fn,i.anisotropy=8,t&&(i.wrapS=i.wrapT=ir,i.repeat.set(t,e)),i}function dp(n){return()=>(n=n*16807%2147483647)/2147483647}function av(){let[t,e]=Ho(256,256),i=dp(5);e.fillStyle="#1c7f52",e.fillRect(0,0,256,256);for(let s=0;s<9e3;s++)e.fillStyle=i()>.5?`rgba(255,255,255,${i()*.05})`:`rgba(0,30,14,${i()*.09})`,e.fillRect(i()*256,i()*256,1+i()*1.6,1);return t}function lv(){let[e,i]=Ho(1024,128),s=dp(19);i.fillStyle="#6b3d1f",i.fillRect(0,0,1024,128);for(let r=0;r<260;r++){let o=s()*128,a=s()*.22;i.strokeStyle=s()>.45?`rgba(38,17,6,${a})`:`rgba(190,120,62,${a*.7})`,i.lineWidth=.6+s()*2.2,i.beginPath();for(let l=0;l<=1024;l+=64){let c=o+Math.sin(l/1024*Math.PI*2+r)*2.5;l?i.lineTo(l,c):i.moveTo(l,c)}i.stroke()}return e}function fp(n,t){let e=t/2,[i,s]=Ho(t,e);if(s.fillStyle=n>8?"#f6f1e4":dc(n),s.fillRect(0,0,t,e),n>8&&(s.fillStyle=dc(n),s.fillRect(0,e*.2,t,e*.6)),n)for(let r of[.25,.75]){s.save(),s.translate(r*t,e/2),s.fillStyle="#f8f4ea",s.beginPath(),s.arc(0,0,e*.185,0,7),s.fill(),s.fillStyle="#15161a",s.font=`600 ${e*(n>9?.215:.26)}px Plex, system-ui, sans-serif`,s.textAlign="center",s.textBaseline="alphabetic";let o=s.measureText(String(n));s.fillText(String(n),0,(o.actualBoundingBoxAscent-o.actualBoundingBoxDescent)/2),(n===6||n===9)&&s.fillRect(-e*.06,e*.115,e*.12,e*.018),s.restore()}else{s.fillStyle="#c8452f";for(let[r,o]of[[.25,.5],[.75,.5],[0,.5],[1,.5],[.5,.5]])s.beginPath(),s.arc(r*t,o*e,e*.028,0,7),s.fill()}return i}function cv(){let n=1.27+vr,t=.635+vr,e=[.0645,.0625],i={},s=new Yi,r=.07;s.moveTo(-We+r,-Xe),s.lineTo(We-r,-Xe),s.quadraticCurveTo(We,-Xe,We,-Xe+r),s.lineTo(We,Xe-r),s.quadraticCurveTo(We,Xe,We-r,Xe),s.lineTo(-We+r,Xe),s.quadraticCurveTo(-We,Xe,-We,Xe-r),s.lineTo(-We,-Xe+r),s.quadraticCurveTo(-We,-Xe,-We+r,-Xe);let o=new qi,a=pn,l=(N,F,L,q)=>Math.atan2(q-N.y,L-N.x),c=(N,F,L,q)=>Math.sqrt(F*F-(L-(q?N.x:N.y))**2),h=(N,F,L,q,X,tt)=>{o.lineTo(L,q),o.absarc(N.x,N.y,F,l(N,F,L,q),l(N,F,X,tt),!1)},[d,u,f,_,M,m]=a,g=c(f,e[0],t),x=c(u,e[1],t),w=c(f,e[0],n,1);o.moveTo(M.x+x,-t),h(m,e[0],m.x-g,-t,n,m.y+w),h(f,e[0],n,f.y-w,f.x-g,t),h(u,e[1],x,t,-x,t),h(d,e[0],d.x+g,t,-n,d.y-w),h(_,e[0],-n,_.y+w,_.x+g,-t),h(M,e[1],-x,-t,x,-t),s.holes.push(o),i.frame=new ho(s,{depth:Mr+.05-.006,bevelEnabled:!0,bevelSize:.006,bevelThickness:.006,bevelSegments:3,curveSegments:20}).rotateX(-Math.PI/2).translate(0,-.05,0);{let N=i.frame.attributes.position,F=i.frame.attributes.uv;for(let L=0;L<N.count;L++){let q=N.getX(L),X=N.getZ(L);Math.abs(X)>t&&Math.abs(q)<n+(Math.abs(X)-t)?F.setXY(L,q/1.1,(X+N.getY(L))*5):F.setXY(L,X/1.1+.37,(q+N.getY(L))*5)}}let v=new Yi,R=We-.012,T=Xe-.012;v.moveTo(-R,-T),v.lineTo(R,-T),v.lineTo(R,T),v.lineTo(-R,T),v.closePath(),a.forEach((N,F)=>{let L=new qi;L.absarc(N.x,N.y,(F%3===1?e[1]:e[0])-.002,0,Math.PI*2,!0),v.holes.push(L)}),i.bed=new fo(v,28).rotateX(-Math.PI/2);{let N=i.bed.attributes.position,F=i.bed.attributes.uv;for(let L=0;L<N.count;L++)F.setXY(L,N.getX(L)*3,N.getZ(L)*3)}let p=[],y=(...N)=>{let F=N.length===4?[0,1,2,0,2,3]:[0,1,2];for(let L of F)p.push(N[L].x,N[L].y,N[L].z)},E=vr*.788/.6157,A=vr*.2419/.9703,C=.1159/Math.SQRT2,O=.1286/2,H=Mr-.002,U=(N,F,L,q)=>{let X=Ae(...N,up),tt=Ae(...F,up),ht=Ae(...N,0),St=Ae(...F,0),Ft=Ae(...L,H),J=Ae(...q,H),Pt=Ae(...L,0),Dt=Ae(...q,0);y(X,tt,J,Ft),y(ht,St,tt,X),y(St,Dt,J,tt),y(Pt,ht,X,Ft)};for(let N of[1,-1])for(let F of[1,-1]){let L=[F*O,N*.635],q=[F*(1.27-C),N*.635],X=[F*(O-A),N*t],tt=[F*(1.27-C+E),N*t];F*N>0?U(L,q,X,tt):U(q,L,tt,X)}for(let N of[1,-1]){let F=.635-C,L=[N*1.27,F],q=[N*1.27,-F],X=[N*n,F+E],tt=[N*n,-F-E];N>0?U(L,q,X,tt):U(q,L,tt,X)}return i.cush=new en,i.cush.setAttribute("position",new Me(p,3)),i.cush.setAttribute("uv",new Me(p.flatMap((N,F)=>F%3===0?[N*3]:F%3===2?[N*3]:[]),2)),i.cush.computeVertexNormals(),i}function Go(n,t,e,i,s,r=0,o=4){let a=o,l=null,c=null;for(let f=0;f<16;f++)if(f!==r&&n[f]){let _=Ri.touch(t-n[f][0],e-n[f][1],i,s,4*.028575*.028575,a);_>=0&&_<a&&(a=_,l=f)}for(let f of hc){let _=i*f.nx+s*f.ny;if(_>=0)continue;let M=t-f.ax,m=e-f.ay,g=M*f.nx+m*f.ny;if(g<0)continue;let x=Math.max(0,(g-.028575)/-_);if(x>=a)continue;let w=(M+i*x)*f.tx+(m+s*x)*f.ty;w<0||w>f.l||(a=x,l=null)}for(let f of ko){let _=Ri.touch(t-f[0],e-f[1],i,s,.028575*.028575,a);_>=0&&_<a&&(a=_,l=null)}let h=null;for(let f=0;f<6;f++){let _=pn[f],M=Ri.touch(t-_.x,e-_.y,i,s,_.r*_.r,a);M>=0&&M<a&&(a=M,l=null,h=f)}let d=t+i*a,u=e+s*a;return l!==null&&(c=[(n[l][0]-d)/(2*.028575),(n[l][1]-u)/(2*.028575)]),{x:d,y:u,t:a,hit:l,n:c,pocket:h}}function pp(n,{onAim:t,onAimEnd:e,onPlace:i,onPlaceEnd:s,onTap:r,onView:o,onEvent:a,onSound:l,onLevel:c,light:h=!1,levels:d,auto:u=!0}={}){let f=new tc({canvas:n,antialias:!0,powerPreference:"high-performance"});f.toneMapping=wo,f.toneMappingExposure=.98,f.shadowMap.enabled=!0,f.shadowMap.autoUpdate=!1;let _=[2,1.5,1.25,1,.8],M=matchMedia("(pointer: coarse)").matches,m={top:h?1:0,low:h?2:M?1:0,...d},g=()=>Math.min(window.devicePixelRatio||1,_[V.top?m.top:m.low]),x=new Vi;x.background=new fe("#1d2a27");let w=new _r(f);x.environment=w.fromScene(new ic,.04).texture,x.environmentIntensity=.55,w.dispose();let v=new ln(24,1,.05,30),R=new Mo("#ffedcb",2.35);R.position.set(-1.2,3.4,1.5),R.castShadow=!0,R.shadow.mapSize.setScalar(2048),Object.assign(R.shadow.camera,{left:-1.7,right:1.7,top:1.2,bottom:-1.2,near:.5,far:6}),R.shadow.bias=-4e-4,R.shadow.normalBias=.002,R.shadow.radius=3,R.layers.enableAll(),x.add(R,R.target);let T=cv(),p=fc(av(),1,1),y=D=>new ii({roughness:.95,metalness:0,...D}),E=(D,z,W=3)=>{let Q=new Se(D,z);return Q.receiveShadow=!!(W&1),Q.castShadow=!!(W&2),Q.layers.set(1),x.add(Q),Q},A=(D,z,W)=>new Ms({map:D,color:z,emissive:new fe(...W)});E(T.bed,A(p,"#d6dcd6",rv),1),E(T.cush,y({map:p,color:"#c4d6c8",side:gn})),E(T.frame,y({map:fc(lv(),1,1),roughness:.42}));let C=new Mi({color:"#070808"}),O=new ii({color:"#1a1512",roughness:.9,side:gn});pn.forEach((D,z)=>{let W=z%3===1?.0625:.0645;E(new no(W,W,.16,28,1,!0),O,0).position.copy(Ae(D.x,D.y,-.08)),E(new ys(W,28).rotateX(-Math.PI/2),C,0).position.copy(Ae(D.x,D.y,-.085))});{let D=new ys(.0078,18).rotateX(-Math.PI/2),z=[];for(let it of[1,-1]){for(let ct of[1,2,3,5,6,7])z.push([-1.27+ct*.3175,it*(.635+.0937)]);for(let ct of[1,2,3])z.push([it*(1.27+.0937),-.635+ct*.3175])}let W=new _s(D,y({color:"#f1e6c8",roughness:.4}),z.length),Q=new qe;z.forEach((it,ct)=>{Q.position.copy(Ae(it[0],it[1],Mr+5e-4)),Q.updateMatrix(),W.setMatrixAt(ct,Q.matrix)}),W.layers.set(1),x.add(W)}let H=(D,z)=>new Mi({color:D,transparent:!0,opacity:z,depthWrite:!1,toneMapped:!1}),U=new bi(1,1).rotateX(-Math.PI/2),N=new Se(U,H("#dff3e4",.28));N.scale.set(.0035,1,2*.635),N.position.copy(Ae(-.635,0,6e-4));let F=new Se(new ys(.006,16).rotateX(-Math.PI/2),H("#dff3e4",.5));F.position.copy(Ae(.635,0,6e-4)),N.layers.set(1),F.layers.set(1),x.add(N,F);let L=new Se(U,H("#ffd772",.1));L.scale.set(1.27+-.635,1,2*.635),L.position.copy(Ae((-.635-1.27)/2,0,5e-4)),L.visible=!1,x.add(L);let q=E(new bi(14,14).rotateX(-Math.PI/2),A(null,"#20302b",ov),0);q.position.y=-.62;let X=new Wn(.16,.56,.16),tt=y({color:"#4d2a14",roughness:.5});for(let D of[-1,1])for(let z of[-.5,.5])E(X,tt).position.copy(Ae(D,z,-.33));let ht=E(new Wn(2*We-.06,.12,2*Xe-.06),tt,2);ht.position.y=-.19;let St=new po(.028575,h?24:36,h?16:24),Ft=(()=>{let[D,z]=Ho(64,64),W=z.createRadialGradient(32,32,4,32,32,31);return W.addColorStop(0,"rgba(0,14,6,.62)"),W.addColorStop(.55,"rgba(0,14,6,.34)"),W.addColorStop(1,"rgba(0,14,6,0)"),z.fillStyle=W,z.fillRect(0,0,64,64),new xs(D)})(),J=[...Array(16)].map((D,z)=>{let W=new Se(St,new mo({map:fc(fp(z,512)),roughness:.13,metalness:0,clearcoat:h?0:.6,clearcoatRoughness:.08}));W.visible=!1;let Q=new Se(U,new Mi({map:Ft,transparent:!0,depthWrite:!1,toneMapped:!1}));return Q.scale.setScalar(.028575*2.9),Q.renderOrder=1,x.add(W,Q),W.userData={i:z,s:Q,drop:null},W}),Pt=new mn,Dt=()=>{let D=V.port||V.scenic?-Math.PI/2:0;return Pt.setFromEuler(new Un(-Math.PI/2,0,0)).premultiply(new mn().setFromAxisAngle(new Y(0,1,0),D))};function Ht(D,z,W,Q=.028575){let it=J[D],ct=it.userData;it.position.copy(Ae(z,W,Q)),it.visible=!0,ct.x=z,ct.y=W,ct.s.visible=Q>.028575*.6&&Q<.028575*3,ct.s.position.copy(Ae(z+.0055,W+.0065,.0012+D*1e-5))}let Rt=D=>{J[D].visible=J[D].userData.s.visible=!1,J[D].userData.drop=null};function Yt(D,z){kt&&lt(),D.forEach((W,Q)=>{if(W){let it=J[Q].visible;Ht(Q,W[0],W[1]),(!it||z)&&J[Q].quaternion.copy(Dt())}else Rt(Q)}),Z()}let ye=new _i;{let D=[[0,0],[.0062,0],[.0065,.006],[.0065,.03],[.0105,.8],[.0145,1.42],[.0135,1.45],[0,1.45]].map(W=>new Mt(...W)),z=(W,Q,it,ct)=>{let Ct=[];for(let Xt=0;Xt<=6;Xt++){let Qt=W+(Q-W)*Xt/6,At=.0065;for(let re=1;re<D.length;re++)Qt>=D[re-1].y&&Qt<=D[re].y&&D[re].y>D[re-1].y&&(At=D[re-1].x+(D[re].x-D[re-1].x)*(Qt-D[re-1].y)/(D[re].y-D[re-1].y));Ct.push(new Mt(Math.max(At,.006),Qt))}let Gt=new Se(new uo(Ct,18),y({color:it,roughness:ct}));ye.add(Gt)};z(0,.012,"#3d6fb0",.9),z(.012,.035,"#f4efe2",.4),z(.035,.82,"#dcb479",.35),z(.82,.86,"#f4efe2",.3),z(.86,1.42,"#5a1f16",.3),z(1.42,1.45,"#17181a",.6),ye.rotation.order="YXZ",ye.visible=!1,x.add(ye)}let Jt=(D,z,W)=>{let Q=new Se(U,H(D,z));return Q.userData.w=W,Q.visible=!1,Q.renderOrder=2,x.add(Q),Q},oe=Jt("#ffffff",.92,.0042),pe=Jt("#ffd772",.95,.0046),ut=Jt("#ffffff",.6,.0034),_t=new Se(new wi(.028575*.86,.028575,40).rotateX(-Math.PI/2),H("#ffffff",.95));_t.visible=!1,_t.renderOrder=2;let mt=new Se(new wi(.028575*1.5,.028575*1.85,48).rotateX(-Math.PI/2),H("#ffd772",.95));mt.visible=!1,mt.renderOrder=2,x.add(_t,mt);let Nt=new Se(new wi(.066,.082,48).rotateX(-Math.PI/2),H("#ffd772",1)),wt=new Se(new wi(.028575*1.12,.028575*1.42,40).rotateX(-Math.PI/2),H("#ffd772",1)),ne=pn.map(D=>{let z=new Se(new wi(.066,.073,40).rotateX(-Math.PI/2),H("#ffd772",.4));return z.position.copy(Ae(D.x,D.y,Mr+.004)),z.visible=!1,x.add(z),z});for(let D of[Nt,wt])D.visible=!1,D.renderOrder=4,x.add(D);wt.material.depthTest=!1,Nt.material.depthTest=!1;let Bt=Jt("#ffffff",.8,.03);Bt.renderOrder=0;{let[D,z]=Ho(128,32),W=z.createImageData(128,32);for(let Q=0;Q<32;Q++)for(let it=0;it<128;it++){let ct=Math.sin((Q+.5)/32*Math.PI)**2*Math.min(1,it/8,(127-it)/8);W.data.set([0,22,10,ct*120],(Q*128+it)*4)}z.putImageData(W,0,0),Bt.material.map=new xs(D),Bt.material.color.set("#fff")}let le=(D,z,W,Q,it)=>{let ct=Math.hypot(Q-z,it-W);if(D.visible=ct>.004,!D.visible)return;let Ct=Math.min(2.4,Math.max(.8,1.15/xt*1e3/4));D.scale.set(ct,1,D.userData.w*Ct),D.position.copy(Ae((z+Q)/2,(W+it)/2,.0022)),D.rotation.y=Math.atan2(it-W,Q-z)},Ot=null,Kt=[1,0],k=0;function Le(){let D=!Ot||!!kt||!J[0].visible;ye.visible=!D;for(let At of[oe,pe,ut,Bt,_t])At.visible=!1;if(D)return;let z=J[0].userData,[W,Q]=Kt,it=J.map(At=>At.visible?[At.userData.x,At.userData.y]:null),ct=.075,Ct=.028575+.012+k*.34,Gt=-Q*(Ot.a??0)*.028575*-1,Xt=W*(Ot.a??0)*.028575*-1;ye.position.copy(Ae(z.x-W*Ct+Gt,z.y-Q*Ct+Xt,.028575+(Ot.b??0)*.028575*.9+Ct*ct*.4)),ye.rotation.set(-Math.PI/2+ct,0,0),ye.rotation.y=Math.atan2(-W,Q),ye.rotation.x=Math.PI/2-ct;{let At=-Ct*1,re=1.45+Ct,te=.01,Ne=.013,Ce=re;for(let[Ln,un,vn]of[[z.x,-W,1.27+vr],[z.y,-Q,.635+vr]])Math.abs(un)>1e-4&&(Ce=Math.min(Ce,((un>0?vn:-vn)-Ln)/un));le(Bt,z.x+W*At+te,z.y+Q*At+Ne,z.x-W*Math.max(Ct,Ce)+te,z.y-Q*Math.max(Ct,Ce)+Ne)}if(Ot.guide==="none")return le(oe,z.x+W*.028575*1.4,z.y+Q*.028575*1.4,z.x+W*.16,z.y+Q*.16);let Qt=Go(it,z.x,z.y,W,Q);if(le(oe,z.x+W*.028575,z.y+Q*.028575,Qt.x-W*(Qt.hit===null?0:.028575),Qt.y-Q*(Qt.hit===null?0:.028575)),_t.visible=!0,_t.position.copy(Ae(Qt.x,Qt.y,.0024)),Qt.hit!==null){let[At,re]=Qt.n,te=it[Qt.hit],Ne=W*At+Q*re,Ce=.1+.05*Ne;Ot.guide==="long"&&(it[0]=null,Ce=Math.min(Ce>9?0:3,Go(it,te[0],te[1],At,re,Qt.hit,3).t)*(Ne<.12?.3:1)),le(pe,te[0]+At*.028575,te[1]+re*.028575,te[0]+At*Math.max(Ce,.028575),te[1]+re*Math.max(Ce,.028575));let Ln=W-Ne*At,un=Q-Ne*re,vn=Ot.guide==="long"?.26:.1;le(ut,Qt.x+Ln*.028575*1.05,Qt.y+un*.028575*1.05,Qt.x+Ln*vn,Qt.y+un*vn)}}function me(D,z){Ot=D,D&&z&&(Kt=[D.x,D.y],k=D.p??0),Le(),Z()}function be(D){if(!Ot)return!1;let z=1-Math.exp(-D/90),W=!1;if(Ot.at&&J[0].visible){let Q=J[0].userData,it=Ot.at[0]-Q.x,ct=Ot.at[1]-Q.y;Math.abs(it)+Math.abs(ct)>5e-4?(Ht(0,Q.x+it*z,Q.y+ct*z),W=!0):(it||ct)&&(Ht(0,Ot.at[0],Ot.at[1]),W=!0)}return It(z)||W}function It(D){let z=[Ot.x-Kt[0],Ot.y-Kt[1]],W=(Ot.p??0)-k;if(Math.abs(z[0])+Math.abs(z[1])<1e-4&&Math.abs(W)<.002)return Kt=[Ot.x,Ot.y],k=Ot.p??0,!1;let Q=Kt[0]+z[0]*D,it=Kt[1]+z[1]*D,ct=Math.hypot(Q,it)||1;return Kt=ct<.02?[Ot.x,Ot.y]:[Q/ct,it/ct],k+=W*D,!0}let ge={pockets:!1,b:null,p:null,hand:!1,kitchen:!1};function qt(D){ge={...ge,...D},Nt.visible=ge.p!==null,ge.p!==null&&Nt.position.copy(Ae(pn[ge.p].x,pn[ge.p].y,Mr+.006)),wt.visible=ge.b!==null&&J[ge.b]?.visible,wt.visible&&wt.position.copy(Ae(J[ge.b].userData.x,J[ge.b].userData.y,.06)),ne.forEach((z,W)=>z.visible=ge.pockets&&W!==ge.p),L.visible=ge.kitchen&&ge.hand,mt.visible=ge.hand&&J[0].visible,mt.visible&&mt.position.copy(Ae(J[0].userData.x,J[0].userData.y,.0023)),Z()}let kt=null,P=null,S=new mn,K=new Y;function pt(D,{onDone:z}={}){lt(),Yt(D.from.map(ct=>ct&&[...ct])),Ot??(Ot={x:D.x,y:D.y,p:Math.min(1,D.v/8),guide:"none"}),Kt=[D.x,D.y];let W=Math.max(k,.12);P={sh:D,onDone:z,t0:performance.now()+110,ev:0,pre:W,hit:!1},qt({hand:!1,pockets:!1}),Z();let Q=P.t0,it=new Ri(D.from,D);for(;it.moving;)it.step();l?.(D.v,it.ev,Q)}function lt(){kt=null,P=null,Ot=null,J.forEach((D,z)=>{D.userData.drop&&Rt(z)})}function Et(D,z){let W=(D-P.t0)/1e3;if(W<0){k=P.pre*Math.max(0,1+W/.11)**0*Math.max(0,-W/.11),Le();return}P.hit||(P.hit=!0,kt=new Ri(P.sh.from,P.sh),k=0,Le());let Q=Math.floor(W/Cs),it=performance.now()+24;for(;kt.moving&&kt.steps<Q&&(kt.step(),!(performance.now()>it&&Q-kt.steps<400)););let ct=Math.max(0,Math.min(1,W/Cs-kt.steps))*Cs;for(;P.ev<kt.ev.length;P.ev++){let Ct=kt.ev[P.ev];a?.(Ct),Ct.k==="pot"&&(J[Ct.b].userData.drop={t:D,x:Ct.x,y:Ct.y,vx:Ct.vx,vy:Ct.vy,p:Ct.p})}for(let Ct of kt.b)Ct.on&&(Ht(Ct.i,Ct.x+Ct.vx*ct,Ct.y+Ct.vy*ct),ft(Ct.i,Ct.wx,Ct.wy,Ct.wz,z));if(!kt.moving&&!J.some(Ct=>Ct.userData.drop)){let Ct=P.onDone;P=null,kt=null,Ot=null,Ct?.()}}function ft(D,z,W,Q,it){let ct=Math.sqrt(z*z+W*W+Q*Q);ct<.001||(K.set(z/ct,Q/ct,-W/ct),J[D].quaternion.premultiply(S.setFromAxisAngle(K,ct*it/1e3)).normalize())}function rt(D,z){let W=!1;return J.forEach((Q,it)=>{let ct=Q.userData.drop;if(!ct)return;let Ct=(D-ct.t)/1e3;if(Ct>.34)return Rt(it);W=!0;let Gt=pn[ct.p],Xt=ct.x+ct.vx*Ct,Qt=ct.y+ct.vy*Ct,At=Xt-Gt.x,re=Qt-Gt.y,te=Math.hypot(At,re),Ne=.064-.028575;te>Ne&&Ct>.02&&(Xt=Gt.x+At/te*Ne,Qt=Gt.y+re/te*Ne),Ht(it,Xt,Qt,.028575-4.9*Ct*Ct*.5-Ct*.05),Q.userData.s.visible=!1,ft(it,-ct.vy/.028575*.6,ct.vx/.028575*.6,0,z)}),W}let V={scenic:!1,port:!0,top:!0,zoom:1,px:0,py:0,el:.42,inset:{t:60,b:130,l:8,r:8}},xt=300,B=1,ot=1,st=1,gt=null,vt=()=>V.scenic?!1:V.top?V.zoom!==1:Math.abs(V.el-.42)>.02||V.zoom!==1;function yt(D=1){B=n.clientWidth||1,ot=n.clientHeight||1;let z=V.inset,W=Math.max(60,B-z.l-z.r),Q=Math.max(60,ot-z.t-z.b),it=z.l+W/2,ct=z.t+Q/2;V.port=Q>W,v.aspect=B/ot;let Ct=Math.tan((v.fov=V.top?20:34)*Math.PI/360),Gt=new Y,Xt=new Y,Qt=new Y,At=V.port?[2*Xe,2*We]:[2*We,2*Xe];if(xt=Math.min(W/At[0],Q/At[1])*V.zoom,V.top){let re=ot/(2*xt*Ct),te=Math.max(0,We-(V.port?Q:W)/2/xt),Ne=Math.max(0,Xe-(V.port?W:Q)/2/xt);V.px=Math.max(-te,Math.min(te,V.px)),V.py=Math.max(-Ne,Math.min(Ne,V.py)),Qt.copy(Ae(V.px,V.py,Mr)),Gt.copy(Qt),Gt.y+=re,Xt.copy(V.port?Ae(1,0):Ae(0,1))}else if(V.scenic){let re=V.port?1:.86;Qt.copy(Ae(.7,0,.03)),Gt.copy(Ae(.7-1.02*re,-.42*re,.5*re)),Xt.set(0,1,0)}else{let re=J[0].visible?J[0].userData:{x:-.635,y:0},[te,Ne]=$t,Ce=(V.port?1.5:1.15)/V.zoom,Ln=V.port?.5:.42;Qt.copy(Ae(re.x+te*Ln,re.y+Ne*Ln,.02)),Gt.copy(Qt).add(Ae(-te*(Ce*Math.cos(V.el)+.12),-Ne*(Ce*Math.cos(V.el)+.12),Ce*Math.sin(V.el)+.1)),Xt.set(0,1,0)}gt&&D<1&&(Gt.lerpVectors(gt.P,Gt,D),Qt.lerpVectors(gt.T,Qt,D),Xt.lerpVectors(gt.U,Xt,D).normalize(),v.fov=gt.f+(v.fov-gt.f)*D),v.up.copy(Xt),v.position.copy(Gt),v.lookAt(Qt),v.userData={P:Gt,T:Qt,U:Xt,f:v.fov},v.setViewOffset(B,ot,B/2-it,ot/2-ct,B,ot),v.updateProjectionMatrix(),v.updateMatrixWorld()}let Vt=!0,$t=[1,0];function dt(){Vt||(gt={...v.userData,P:v.position.clone(),U:v.up.clone(),T:v.userData.T.clone(),f:v.fov},st=performance.now(),Z())}let Wt=()=>o?.({off:vt(),top:V.top});function he(D,z=!1){V.top===D&&V.scenic===z||(V.top=D,V.scenic=z,V.zoom=1,V.px=V.py=0,V.el=.42,$t=[...Kt],dt(),Tt(),Wt())}function I(){V.zoom=1,V.px=V.py=0,V.el=.42,dt(),Wt()}function $(D,z,W){let Q=V.top&&Te(z,W);if(V.zoom=Math.min(3,Math.max(1,D)),V.zoom<1.03&&(V.zoom=1),yt(),Q){let it=Te(z,W);it&&(V.px+=Q.x-it.x,V.py+=Q.y-it.y,yt())}Z(),Wt()}let at=new So,bt=new bn(new Y(0,1,0),-.028575),jt=new Mt,ae=new Y;function Te(D,z){let W=n.getBoundingClientRect();return jt.set((D-W.left)/W.width*2-1,1-(z-W.top)/W.height*2),at.setFromCamera(jt,v),at.ray.intersectPlane(bt,ae)?{x:ae.x,y:-ae.z}:null}let Ge=(D,z,W=.028575)=>{let Q=Ae(D,z,W).project(v);return[(Q.x+1)/2*B,(1-Q.y)/2*ot]},He=new Map,ie=null,Ze=null,rs={aim:!1,hand:!1};n.addEventListener("pointerdown",D=>{if(n.setPointerCapture?.(D.pointerId),He.set(D.pointerId,[D.clientX,D.clientY]),He.size>1){ie?.k==="hand"&&s?.(),ie=null;let[ct,Ct]=[...He.values()];Ze={d:Math.hypot(ct[0]-Ct[0],ct[1]-Ct[1]),z:V.zoom,m:[(ct[0]+Ct[0])/2,(ct[1]+Ct[1])/2]};return}let z=Te(D.clientX,D.clientY),W=J[0].userData,Q=D.pointerType==="touch",it=rs.aim?"aim":"pan";if(rs.hand&&z&&J[0].visible){let ct=Ge(W.x,W.y);Math.hypot(ct[0]-D.clientX,ct[1]-D.clientY)<(Q?38:26)&&(it="hand")}ie={k:it,x:D.clientX,y:D.clientY,lx:D.clientX,ly:D.clientY,f:z,moved:!1,touch:Q,off:z&&it==="hand"?[W.x-z.x,W.y-z.y]:null,el:V.el}}),n.addEventListener("pointermove",D=>{if(!He.has(D.pointerId))return;if(He.set(D.pointerId,[D.clientX,D.clientY]),Ze&&He.size===2){let[W,Q]=[...He.values()],it=Math.hypot(W[0]-Q[0],W[1]-Q[1]),ct=[(W[0]+Q[0])/2,(W[1]+Q[1])/2],Ct=V.top&&Te(...Ze.m),Gt=Ct&&Te(...ct);if(Ct&&Gt){let Xt=Ct.x-Gt.x,Qt=Ct.y-Gt.y;V.px+=Xt,V.py+=Qt}Ze.m=ct,$(Ze.z*it/Ze.d,...ct);return}if(!ie)return;if(!ie.moved){if(Math.hypot(D.clientX-ie.x,D.clientY-ie.y)<(ie.touch?7:3))return;ie.moved=!0,ie.lx=D.clientX,ie.ly=D.clientY,ie.f=Te(D.clientX,D.clientY);return}if(ie.k==="aim"&&!V.top){let W=(D.clientX-ie.lx)*.0042,Q=Math.cos(W),it=Math.sin(-W);t?.(Kt[0]*Q-Kt[1]*it,Kt[0]*it+Kt[1]*Q),V.el=Math.min(1.25,Math.max(.16,V.el+(D.clientY-ie.ly)*.004)),ie.lx=D.clientX,ie.ly=D.clientY,Wt(),Z();return}let z=Te(D.clientX,D.clientY);if(z){if(ie.k==="hand"){i?.(z.x+ie.off[0],z.y+ie.off[1]);return}if(ie.k==="aim"&&ie.f){let W=J[0].userData,Q=ie.f.x-W.x,it=ie.f.y-W.y,ct=z.x-W.x,Ct=z.y-W.y,Gt=Math.max(.3*.3,Math.hypot(Q,it)*Math.hypot(ct,Ct)),Xt=Math.max(-.6,Math.min(.6,(Q*Ct-it*ct)/Gt)),Qt=Math.sqrt(1-Xt*Xt);ie.f={...z},t?.(Kt[0]*Qt-Kt[1]*Xt,Kt[0]*Xt+Kt[1]*Qt);return}if(ie.k==="pan"&&V.top&&V.zoom>1&&ie.f){let W=Te(ie.lx,ie.ly);V.px+=W.x-z.x,V.py+=W.y-z.y,ie.lx=D.clientX,ie.ly=D.clientY,yt(),Z()}else if(ie.k==="pan"&&!V.top){let W=(D.clientX-ie.lx)*.005,Q=Math.cos(W),it=Math.sin(-W);$t=[$t[0]*Q-$t[1]*it,$t[0]*it+$t[1]*Q],V.el=Math.min(1.25,Math.max(.16,V.el+(D.clientY-ie.ly)*.004)),ie.lx=D.clientX,ie.ly=D.clientY,ie.own=!0,Wt(),Z()}}});let Ar=D=>{let z=ie;if(He.delete(D.pointerId),He.size<2&&(Ze=null),ie=null,!z)return;if(z.k==="hand"&&z.moved)return s?.();if(z.moved){z.k==="aim"&&e?.();return}if(D.type!=="pointerup")return;let W=Te(D.clientX,D.clientY);if(!W)return;let Q=null,it=.06,ct=null,Ct=Math.max(.05,20/xt);for(let Gt=1;Gt<16;Gt++)if(J[Gt].visible){let Xt=Math.hypot(J[Gt].userData.x-W.x,J[Gt].userData.y-W.y);Xt<it&&(it=Xt,Q=Gt)}pn.forEach((Gt,Xt)=>{Math.hypot(Gt.x-W.x,Gt.y-W.y)<.075+Ct*.6&&(ct=Xt)}),Q!==null&&it<.028575&&(ct=null),r?.({ball:ct===null?Q:null,pocket:ct,x:W.x,y:W.y})};n.addEventListener("pointerup",Ar),n.addEventListener("pointercancel",Ar),n.addEventListener("wheel",D=>{D.preventDefault(),$(V.zoom*Math.exp(-D.deltaY*.0014),D.clientX,D.clientY)},{passive:!1});let os=x.background,Rr=new Vi,jo=new Ss(-1,1,1,-1,0,1),Di=new Fn({uniforms:{t:{value:null}},depthTest:!1,depthWrite:!1,toneMapped:!1,vertexShader:"varying vec2 u;void main(){u=uv;gl_Position=vec4(position.xy,0.,1.);}",fragmentShader:"uniform sampler2D t;varying vec2 u;void main(){gl_FragColor=vec4(texture2D(t,u).rgb,1.);}"});{let D=new Se(new bi(2,2),Di);D.frustumCulled=!1,Rr.add(D)}let Dc=new Mi({colorWrite:!1,side:gn}),yn=null,as="",ta="";function Bs(){let D=v.matrixWorld.elements.join()+v.projectionMatrix.elements.join()+f.domElement.width+"x"+f.domElement.height,z=D===ta;if(ta=D,!z&&as!==D)return x.background=os,v.layers.enableAll(),f.autoClear=!0,f.render(x,v),"all";if(as!==D){let W=f.domElement.width,Q=f.domElement.height;(yn?.image.width!==W||yn?.image.height!==Q)&&(yn?.dispose(),yn=new Qr(W,Q),yn.minFilter=yn.magFilter=ze,yn.generateMipmaps=!1,Di.uniforms.t.value=yn),x.background=os,v.layers.set(1),f.autoClear=!0,f.render(x,v),f.copyFramebufferToTexture(yn),as=D}else f.autoClear=!0,f.render(Rr,jo);return x.background=null,f.autoClear=!1,V.top||(f.clearDepth(),x.overrideMaterial=Dc,v.layers.set(1),f.render(x,v),x.overrideMaterial=null),v.layers.set(0),f.render(x,v),v.layers.enableAll(),f.autoClear=!0,"fast"}let ls=()=>{as="",f.shadowMap.needsUpdate=!0},ks=!1,b=0,G=!1,nt=[];function Z(){!ks&&!Vt&&(ks=!0,requestAnimationFrame(j))}function j(){ks=!1;let D=performance.now(),z=Math.min(200,D-b),W=!1;if(P&&(Et(D,Math.min(z,60)),W=!0),rt(D,z)&&(W=!0),!P&&Ot&&be(z)&&(W=!0,Le()),mt.visible){let ct=1+Math.sin(D/240)*.07;mt.scale.set(ct,1,ct),W=!0}let Q=1,it=!!gt;if(gt&&(Q=Math.min(1,(D-st)/650),Q=1-(1-Q)**3,Q>=1?gt=null:W=!0),!V.top&&Ot&&!P){let ct=Math.min(1,z/70),Ct=$t[0]+(Kt[0]-$t[0])*ct,Gt=$t[1]+(Kt[1]-$t[1])*ct,Xt=Math.hypot(Ct,Gt)||1;Math.abs(Ct/Xt-Kt[0])+Math.abs(Gt/Xt-Kt[1])>.001&&(W=!0),$t=[Ct/Xt,Gt/Xt]}(W||!V.top||it)&&yt(Q),Bs(),W&&G?Lt(D-b):nt=[],b=D,G=W,W&&Z()}function Lt(D){if(!u||D>250||document.hidden){nt=[];return}if(nt.push(D),nt.length<16)return;let z=nt.sort((Q,it)=>Q-it)[8];nt=[];let W=V.top?"top":"low";z>25&&m[W]<_.length-1&&(m[W]=Math.min(_.length-1,m[W]+(z>50?2:1)),c?.({...m}),Tt())}let zt="";function Tt(){let D=n.clientWidth,z=n.clientHeight;if(!D||!z)return;let W=g();(f.getPixelRatio()!==W||zt!==D+"x"+z)&&(zt=D+"x"+z,f.setPixelRatio(W),f.setSize(D,z,!1),ls());let Q=V.port;yt(),Q!==V.port&&!P&&J.forEach(it=>{it.visible&&it.userData.still!==!1&&it.quaternion.copy(Dt())}),Z()}return addEventListener("resize",Tt),n.addEventListener("webglcontextrestored",()=>{yn=null,ls(),Z()}),document.fonts?.load?.("600 40px Plex").then(()=>{J.forEach((D,z)=>{D.material.map.dispose(),D.material.map=fc(fp(z,512)),D.material.needsUpdate=!0}),Z()}),{place:Yt,setAim:me,setMark:qt,play:pt,stop:lt,setTop:he,resetView:I,screenOf:Ge,floorAt:Te,view:V,cam:v,gl:f,scene:x,resize:Tt,get level(){return{...m}},draw:Bs,repaint:ls,get dir(){return Kt},get busy(){return!!P},get idle(){return!P&&!gt&&!J.some(D=>D.userData.drop)},get ppm(){return xt},moveCue(D,z){Ht(0,D,z),mt.visible&&mt.position.copy(Ae(D,z,.0023)),Le(),Z()},setCan(D){rs={...rs,...D}},at:D=>J[D].visible?[J[D].userData.x,J[D].userData.y]:null,setInset(D){let z=JSON.stringify(D);z!==V.ik&&(V.ik=z,Object.assign(V.inset,D),Tt())},start(){Vt=!1,Tt(),ls(),Z()},render(){yt(),ls(),Bs(),Bs()},rect(){let D=V.inset,z=Math.max(60,B-D.l-D.r),W=Math.max(60,ot-D.t-D.b),Q=W>z,it=Q?[2*Xe,2*We]:[2*We,2*Xe],ct=Math.min(z/it[0],W/it[1]);return{x:D.l+(z-it[0]*ct)/2,y:D.t+(W-it[1]*ct)/2,w:it[0]*ct,h:it[1]*ct,s:ct,port:Q,rail:gu*ct}},finish(){if(!P)return;let D=P.onDone;P=null,kt=null,Ot=null,D?.()},wake:Z}}var wu={};Fp(wu,{FOOT:()=>Is,HEAD:()=>Rn,HL:()=>xn,HW:()=>An,OPTIONS:()=>Sr,R:()=>ue,SEATS:()=>_c,behind:()=>Pi,choose:()=>_u,decide:()=>Su,expire:()=>bu,foe:()=>ji,foulText:()=>Mc,freeSpot:()=>Ps,fresh:()=>Xo,inHand:()=>$n,inside:()=>mu,judge:()=>mp,kindOf:()=>Ci,left:()=>yc,merge:()=>vu,nearest:()=>zo,needCall:()=>vc,newRack:()=>Vo,newerPerm:()=>bc,nextGame:()=>Mu,onEight:()=>Ds,open:()=>Wo,outcome:()=>qo,permOk:()=>xu,rack:()=>xc,settle:()=>Ec,stamp:()=>yu,strike:()=>Tc,tally:()=>wc,timeFoul:()=>gp,turnSeat:()=>ts,turnTeam:()=>xp,valid:()=>Sc});var _c={1:["a1","b1"],2:["a1","b1","a2","b2"]},Ci=n=>n===8?"e":n<8?"s":"t",ji=n=>n==="a"?"b":"a";function xc(n){let t=n%2147483646+1,e=u=>(t=t*48271%2147483647)%u,i=()=>(e(2001)-1e3)/1e7,s=cp(3e-4).map(([u,f])=>[u+i(),f+i()]),r=Array(16).fill(null),o=u=>{for(let f=u.length-1;f>0;f--){let _=e(f+1);[u[f],u[_]]=[u[_],u[f]]}return u},a=o([1,2,3,4,5,6,7]),l=o([9,10,11,12,13,14,15]),c=e(2),h=Array(15);h[4]=8,h[10]=c?a.pop():l.pop(),h[14]=c?l.pop():a.pop();let d=o([...a,...l]);for(let u=0;u<15;u++)h[u]??(h[u]=d.pop()),r[h[u]]=s[u];return r[0]=[...pu],r}var Vo=(n,t)=>({b:xc(n),t,i:{a:0,b:0},ph:"break",grp:{a:null,b:null},pk:null,pots:[],win:null,why:null,br:t}),yc=(n,t)=>{let e=n.grp[t],i=0;if(e)for(let s=1;s<16;s++)Ci(s)===e&&n.b[s]&&i++;return i},Wo=n=>!n.grp.a,Ds=(n,t)=>!!n.grp[t]&&yc(n,t)===0,$n=n=>n.ph==="break"||n.ph==="hand"||n.ph==="kitchen",Pi=n=>n.ph==="break"||n.ph==="kitchen",vc=(n,t)=>n.ph==="break"||n.ph==="pick"||n.ph==="over"?null:Ds(n,n.t)?"eight":t==="std"?"both":null,hv={scratch:"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062F\u062E\u0644\u062A \u0627\u0644\u062C\u064A\u0628",none:"\u0645\u0627 \u0644\u0645\u0633 \u0623\u064A \u0643\u0631\u0629",wrong:"\u0644\u0645\u0633 \u0623\u0648\u0644 \u0634\u064A \u0643\u0631\u0629 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",eight:"\u0644\u0645\u0633 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0634\u064A",rail:"\u0645\u0627 \u0648\u0635\u0644\u062A \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629",off:"\u0637\u0644\u0639\u062A \u0643\u0631\u0629 \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",line:"\u0636\u0631\u0628 \u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637 \u0642\u0628\u0644 \u0645\u0627 \u062A\u0639\u062F\u0651\u064A\u0647 \u0627\u0644\u0628\u064A\u0636\u0627\u0621",time:"\u0627\u0646\u062A\u0647\u0649 \u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629"},Mc=n=>hv[n]??"";function mp(n,t,e,i){let s=n.t,r=ji(s),o={...n,b:t.b.map(T=>T&&[...T]),i:{...n.i},grp:{...n.grp},pk:null,pots:[...n.pots]},a=t.pots.filter(T=>T[0]!==0),l=t.pots.some(T=>T[0]===0)||t.off.includes(0),c=t.off.filter(T=>T),h=a.find(T=>T[0]===8),d=c.includes(8),u=T=>(o.t=r,o.i[s]^=1,o.ph=T,o),f=()=>(o.ph="play",o),_=(T,p)=>(o.ph="over",o.win=T,o.why=p,o),M=T=>{for(let p of a)(p[0]!==8||T)&&o.pots.push(p[0])},m=null,g=null,x=(T,p={})=>({g:T,foul:m,say:g,pots:a.map(y=>y[0]),...p}),w=Ds(n,s),v=Wo(n);if(t.first===null)m="none";else if(n.ph!=="break"){let T=Ci(t.first);(v?T==="e":w?T!=="e":T!==n.grp[s])?m=T==="e"?"eight":"wrong":Pi(n)&&!t.ok?m="line":!t.rail&&!a.length&&(m="rail")}if(l&&(m="scratch"),c.length&&(m="off"),n.ph==="break"){if(h||d){for(let p of a)p[0]!==8&&o.pots.push(p[0]);return o.b[8]=null,o.ph="pick",o.pk={k:m?"eightFoul":"eight",by:m?r:s,from:s},m&&(o.t=r,o.i[s]^=1,o.b[0]=null),g=m?"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629 \u0645\u0639 \u062E\u0637\u0623":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629",x(o)}M();let T=a.length||t.railed>=4;return m&&T?(g="\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u0627\u0644\u064A\u062F \u0648\u0631\u0627 \u0627\u0644\u062E\u0637",x(u("kitchen"))):T?a.length?(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(f())):(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(u("play"))):(u("pick"),o.pk={k:m?"badFoul":"bad",by:r,from:s},g="\u0643\u0633\u0631\u0629 \u0646\u0627\u0642\u0635\u0629: \u0644\u0627\u0632\u0645 \u0664 \u0643\u0631\u0627\u062A \u062A\u0644\u0645\u0633 \u0627\u0644\u062D\u0627\u0641\u0629",x(o))}if(d)return M(),x(_(r,"off8"));if(h)return M(!0),w?m?x(_(r,"foul8")):i&&i.p!==h[1]?x(_(r,"pocket")):x(_(s,"win")):x(_(r,"early"));if(M(),m)return x(u("hand"));let R=e==="std"&&!w?a.filter(T=>i&&T[0]===i.b&&T[1]===i.p):a;if(v&&R.length){let T=Ci(R[0][0]);return o.grp[s]=T,o.grp[r]=T==="s"?"t":"s",x(f(),{took:T})}return!w&&R.some(T=>Ci(T[0])===n.grp[s])?x(f()):(a.length&&e==="std"&&!w&&!R.length&&(g="\u062F\u062E\u0644\u062A \u0643\u0631\u0629 \u063A\u064A\u0631 \u0627\u0644\u0644\u064A \u062D\u062F\u062F\u0647\u0627"),x(u("play")))}function gp(n){let t=ji(n.t),e={...n,i:{...n.i,[n.t]:n.i[n.t]^1},t,pk:null};return n.ph==="break"?{...e,ph:"break",br:t}:n.ph==="pick"?_u(n,Sr[n.pk.k][0][0],1):{...e,ph:Pi(n)?"kitchen":"hand"}}var Sr={bad:[["go","\u0623\u0643\u0645\u0644 \u0639\u0644\u0649 \u0627\u0644\u0648\u0636\u0639"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],badFoul:[["hand","\u0622\u062E\u0630 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],eight:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0623\u0643\u0645\u0644"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631"]],eightFoul:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u064A"],["rerack","\u064A\u0639\u064A\u062F \u062E\u0635\u0645\u064A \u0627\u0644\u0643\u0633\u0631\u0629"]]};function _u(n,t,e){if(n.ph!=="pick"||!Sr[n.pk.k].some(a=>a[0]===t))return null;let{k:i,by:s,from:r}=n.pk;if(t==="rerack")return{...Vo(e,i==="eightFoul"?r:s),i:n.i};let o={...n,b:n.b.map(a=>a&&[...a]),pk:null,t:s};return t==="spot"?(o.b[8]=null,o.b[8]=hp(o.b,8),o.ph=i==="eightFoul"?"kitchen":"play"):o.ph=t==="hand"?"kitchen":"play",o}var Xo=(n={})=>{let t=n.n??1,e=n.br??"a",i=n.seed??1;return{n:t,mode:1,rule:"free",clock:0,aim:"long",h:null,seats:{a1:null,b1:null,a2:null,b2:null},on:!1,sv:0,q:0,e:null,re:{a:0,b:0},sc:[0,0],pm:{v:0,open:!1,mute:[],ok:[]},sh:null,...n,br:void 0,g:Vo(i,e),seed:i}},Ls=Number.isFinite,mc=Number.isInteger,uv=n=>n===null||typeof n?.id=="string"&&n.id.length<24&&typeof n.nm=="string"&&n.nm.length<24,_p=n=>Array.isArray(n)&&n.length===16&&n.every(t=>t===null||Array.isArray(t)&&Ls(t[0])&&Ls(t[1])&&Math.abs(t[0])<1.5&&Math.abs(t[1])<.85),fv=n=>n===null||n&&_p(n.from)&&Ls(n.x)&&Ls(n.y)&&Ls(n.v)&&n.v>0&&n.v<12&&Ls(n.a)&&Ls(n.b)&&Math.abs(n.a)<=1&&Math.abs(n.b)<=1,xu=n=>!!n&&mc(n.v)&&n.v>=0&&typeof n.open=="boolean"&&[n.mute,n.ok].every(t=>Array.isArray(t)&&t.length<80&&t.every(e=>typeof e=="string"&&e.length<24));function Sc(n){return!!n&&mc(n.n)&&n.n>0&&mc(n.q)&&n.q>=0&&(n.mode===1||n.mode===2)&&["free","std"].includes(n.rule)&&[0,30,60].includes(n.clock)&&["long","short","none"].includes(n.aim)&&mc(n.sv)&&n.seats&&["a1","a2","b1","b2"].every(t=>uv(n.seats[t]))&&n.g&&_p(n.g.b)&&["a","b"].includes(n.g.t)&&["break","play","hand","kitchen","pick","over"].includes(n.g.ph)&&n.g.grp&&n.g.i&&Array.isArray(n.g.pots)&&(n.g.ph!=="pick"||!!Sr[n.g.pk?.k])&&fv(n.sh)&&Array.isArray(n.sc)&&n.sc.length===2&&n.re&&xu(n.pm)}var yu=n=>[n.n,n.sv,n.q,n.e?1:0,n.re.a,n.re.b,n.pm.v].join("."),gc=(n,t)=>JSON.stringify(t)<JSON.stringify(n)?t:n,bc=(n,t)=>xu(t)?t.v>n.v?t:t.v<n.v?n:gc(n,t):n,pc=n=>n.sh?1:0;function vu(n,t){if(!Sc(t))return n;let e=o=>({seats:o.seats,sv:o.sv,on:o.on,mode:o.mode,rule:o.rule,clock:o.clock,aim:o.aim,h:o.h}),i={...t.sv>n.sv?e(t):t.sv<n.sv?e(n):gc(e(n),e(t)),pm:bc(n.pm,t.pm)};if(t.n!==n.n)return{...t.n>n.n?t:n,...i};let s=o=>({q:o.q,g:o.g,sh:o.sh,seed:o.seed});return{...t.q>n.q?t:t.q<n.q?n:pc(n)!==pc(t)?pc(n)>pc(t)?n:t:gc(s(n),s(t)).g===n.g?n:t,...i,e:n.e&&t.e?gc(n.e,t.e):n.e??t.e,re:{a:n.re.a|t.re.a,b:n.re.b|t.re.b}}}var xp=n=>n.g.ph==="pick"?n.g.pk.by:n.g.t,ts=n=>{let t=xp(n);return t+(n.mode===2?n.g.i[t]+1:1)};function qo(n){return n.e?{win:ji(n.e.by),why:"resign"}:n.g.ph==="over"?{win:n.g.win,why:n.g.why}:null}var wc=n=>{let t=qo(n),e=[...n.sc];return t&&e[t.win==="a"?0:1]++,e},Mu=n=>Xo({n:n.n+1,mode:n.mode,rule:n.rule,clock:n.clock,aim:n.aim,h:n.h,seats:n.seats,sv:n.sv,on:n.on,sc:wc(n),pm:n.pm,seed:(n.seed*48271+11)%2147483647,br:n.n%2?"b":"a"});function Tc(n,t,e){let i=n.g;if(!t||i.ph==="pick"||i.ph==="over")return null;let s=i.b.map(a=>a&&[...a]);if($n(i)){let a=t.at??s[0]??[...pu];if(s[0]=null,!mu(a[0],a[1],Pi(i))||!Ps(s,a[0],a[1]))return null;s[0]=[a[0],a[1]]}if(!s[0])return null;let r=Math.sqrt(t.x*t.x+t.y*t.y);if(!(r>0)||!(t.v>0))return null;let o={from:s,x:t.x/r,y:t.y/r,v:t.v,a:t.a??0,b:t.b??0,call:t.call??null};return{sh:o,...Ec({...n,g:i},o)}}function Ec(n,t,e){let i=e??uc(t.from,t),s=mp({...n.g,b:t.from},i,n.rule,t.call);return{r:i,j:s,S:{...n,q:n.q+1,g:s.g,sh:{...t,r:i,foul:s.foul,say:s.say,took:s.took??null,by:n.g.t,ph:n.g.ph}}}}var Su=(n,t,e)=>{let i=_u(n.g,t,e);return i&&{...n,q:n.q+1,g:i,sh:null,seed:e}},bu=(n,t)=>n.g.ph==="over"?null:{...n,q:n.q+1,g:gp(n.g),sh:null,tf:n.q+1};var De,Yo,ai,Us=[],Rc=0,Ii=()=>{try{if(!De||De.state==="closed"){De=new(window.AudioContext||window.webkitAudioContext)({latencyHint:"interactive"});let n=De.createDynamicsCompressor();n.threshold.value=-9,n.knee.value=6,n.ratio.value=12,n.attack.value=.002,n.release.value=.1,Yo=De.createGain(),Yo.gain.value=.9,Yo.connect(n).connect(De.destination)}return De.state!=="running"&&De.resume().catch(()=>{}),!0}catch{return!1}};function Ns(n,t,e,i,s="sine",r=n){let o=De.createOscillator(),a=De.createGain();o.type=s,o.frequency.setValueAtTime(n,t),o.frequency.exponentialRampToValueAtTime(r,t+e),a.gain.setValueAtTime(1e-4,t),a.gain.exponentialRampToValueAtTime(i,t+.006),a.gain.exponentialRampToValueAtTime(1e-4,t+e),o.connect(a).connect(Yo),o.start(t),o.stop(t+e)}function Tu(){let n=77,t=()=>(n=n*16807%2147483647)/10737418235e-1-1,e=(a,l)=>{let c=Math.round(a*44100),h=De.createBuffer(1,c,44100),d=h.getChannelData(0);l(d,c);let u=0;for(let f of d)u=Math.max(u,Math.abs(f));for(let f=0;f<c;f++)d[f]*=Math.min(1,(c-f)/200)/u;return h},i=(a,l,c,h)=>{let d=Math.round(l*44100),u=Math.max(6,Math.round(c*44100));for(let f=0;f<u&&d+f<a.length;f++){let _=f/u;a[d+f]+=h*Math.sin(2*Math.PI*_)*Math.sin(Math.PI*_)}},s=(a,l,c,h,d)=>{let u=Math.round(l*44100);for(let f=0;u+f<a.length;f++){let _=f/44100;a[u+f]+=d*Math.sin(2*Math.PI*c*_)*Math.exp(-_/h)*Math.min(1,f/8)}},r=(a,l,c,h,d)=>{let u=Math.round(l*44100),f=1-Math.exp(-2*Math.PI*c/44100),_=0,M=0;for(let m=0;u+m<a.length;m++)_+=f*(t()-_),M+=f*.25*(_-M),a[u+m]+=d*3*(_-M)*Math.exp(-m/44100/h)},o=(a,l)=>e(.06,c=>{i(c,2e-4,a,1),i(c,.0019,a*1.2,-.34),i(c,.0034,a*1.3,.22),i(c,.0058,a*1.4,-.13),s(c,3e-4,l?1450:1900,.0045,.2),s(c,3e-4,l?2300:3150,.0028,.16),r(c,4e-4,l?2200:4200,.0065,.1)});return{hard:[o(34e-5),o(38e-5),o(42e-5)],soft:[o(58e-5,1),o(66e-5,1)],rail:e(.2,a=>{s(a,0,92,.03,.6),s(a,0,205,.02,.6),s(a,0,390,.013,.4),r(a,0,900,.011,.9)}),cue:e(.1,a=>{i(a,2e-4,.0011,.9),s(a,4e-4,430,.011,.42),s(a,4e-4,1080,.006,.24),r(a,0,1500,.004,.25)}),pot:e(.5,a=>{s(a,.03,118,.04,.9),r(a,.025,900,.02,.9),s(a,.03,310,.014,.3);for(let[l,c]of[[.125,.5],[.205,.3],[.262,.17]])i(a,l,8e-4,c),s(a,l,760,.008,c*.5),s(a,l,190,.02,c*.5)})}}var Ac=(n,t)=>Math.min(1,Math.max(0,n)/t)**.7;function vp(n,t,e,i=1){if(e<.004)return;let s=De.createBufferSource(),r=De.createGain();s.buffer=n,s.playbackRate.value=i,r.gain.value=e,s.connect(r).connect(Yo),s.start(t),Us.push(s),s.onended=()=>{Us=Us.filter(o=>o!==s),r.disconnect()}}var dv=n=>n[Math.floor(Math.random()*n.length)],pv=()=>.96+Math.random()*.08;function mv(n,t){let e=[{k:"cue",t:0,v:.3+.6*Ac(n,8)}],i=null,s=()=>{if(!i)return;let r=Math.min(1,Math.sqrt(i.e)),o=Math.min(5,i.n);for(let a=0;a<o;a++)e.push({k:"hit",t:i.t+(a?.004*a+.002*(a%2):0),v:r*.8**a*(o>1?.9:.85)});i=null};for(let r of t)if(r.k==="hit"){let o=Ac(r.v,5);if(r.v<.03)continue;i&&r.t-i.t<.006?(i.e+=o*o*.5,i.n++):(s(),i={t:r.t,e:o*o,n:1})}else r.k==="rail"&&r.v>.1?e.push({k:"rail",t:r.t,v:.62*Ac(r.v,5)}):r.k==="pot"&&e.push({k:"pot",t:r.t,v:.4+.45*Ac(r.v,4)});return s(),e.sort((r,o)=>r.t-o.t)}function yp(n,t,e){if(e!==Rc||De.state!=="running")return;ai??(ai=Tu());let i=De.currentTime+(t-performance.now())/1e3;for(let s of n){let r=i+s.t;if(r<De.currentTime-.03)continue;let o=Math.max(r,De.currentTime);vp(s.k==="hit"?dv(s.v>.34?ai.hard:ai.soft):ai[s.k],o,s.v,pv())}}var Cn={unlock(){Ii()&&!ai&&(ai=Tu())},renew(){let n=De;De=null,Us=[],Rc++;try{n?.close()}catch{}Ii()},hush(){Rc++;for(let n of Us)try{n.stop()}catch{}Us=[]},shot(n,t,e){if(document.hidden||!Ii())return;let i=++Rc,s=mv(n,t);De.state==="running"?yp(s,e,i):De.resume().then(()=>yp(s,e,i)).catch(()=>{})},foul(){if(!Ii())return;let n=De.currentTime;Ns(230,n,.2,.16,"triangle",180),Ns(172,n+.17,.3,.16,"triangle",130)},turn(){if(!Ii())return;let n=De.currentTime;Ns(523,n,.16,.09,"triangle",523),Ns(784,n+.12,.26,.09,"triangle",784)},tick(){Ii()&&(ai??(ai=Tu()),vp(ai.soft[0],De.currentTime,.3))},join(){if(!Ii())return;let n=De.currentTime;[392,440,587].forEach((t,e)=>Ns(t,n+e*.11,.42,.1,"triangle",t))},win(){if(!Ii())return;let n=De.currentTime;[523,659,784,1047].forEach((t,e)=>Ns(t,n+e*.13,.5,.1,"triangle",t))},lose(){if(!Ii())return;let n=De.currentTime;[392,330,262].forEach((t,e)=>Ns(t,n+e*.17,.45,.1,"triangle",t))},get waiting(){return Us.length}};var $o={s:"\u0627\u0644\u0633\u0627\u062F\u0629",t:"\u0627\u0644\u0645\u062E\u0637\u0637\u0629"},Rp={win:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0645\u062D\u062F\u062F",early:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0642\u0628\u0644 \u0645\u0627 \u064A\u062E\u0644\u0651\u0635 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",foul8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0645\u0639 \u062E\u0637\u0623",pocket:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u062C\u064A\u0628 \u063A\u064A\u0631 \u0627\u0644\u0645\u062D\u062F\u062F",off8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0637\u0644\u0639\u062A \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",resign:"\u0627\u0646\u0633\u062D\u0627\u0628"},gv=n=>n===1?"\u0628\u0627\u0642\u064A \u0643\u0631\u0629":n===2?"\u0628\u0627\u0642\u064A \u0643\u0631\u062A\u064A\u0646":`\u0628\u0627\u0642\u064A ${rn(n)} \u0643\u0631\u0627\u062A`,Re={x:1,y:0,a:0,b:0},In=0,Jn=null,Fs={b:null,p:null},ns=null,Zo="",Li=null,Zn={k:"",at:0,guess:!1},Eu=!1,Au=!1,Pc="",br=!1,Mp=0,Cc="",Cp=0,es=()=>et.S.mode===2,Er=()=>et.S.n+":"+et.S.q,Bn=()=>qo(et.S),Ko=()=>et.S.on&&!Bn(),Pn=()=>et.mySeat()?.[0]??null,Ru=()=>Li??et.S.g,Lu=()=>1+Math.floor(Math.random()*2e9);function Qo(){let n=ts(et.S),t=n[0]+(n[1]==="1"?"2":"1");return es()&&!et.present(n)&&et.present(t)?t:n}var is=()=>et.entered&&Ko()&&!de.busy&&et.mySeat()===Qo(),ke=()=>is()&&et.S.g.ph!=="pick",Du=()=>is()&&et.S.g.ph==="pick",Cu=()=>Math.max(0,Date.now()-Zn.at),_v=n=>`${n.rule==="std"?"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u0627\u0644\u0631\u0633\u0645\u064A":"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u062D\u0631"}\u060C ${n.clock?rn(n.clock)+" \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0636\u0631\u0628\u0629":"\u0628\u062F\u0648\u0646 \u0648\u0642\u062A"}\u060C \u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628 ${{long:"\u0637\u0648\u064A\u0644",short:"\u0642\u0635\u064A\u0631",none:"\u0645\u0642\u0641\u0648\u0644"}[n.aim]}`,de=pp(Zt("#board"),{light:(window.GAME_CFG??{}).light??(navigator.deviceMemory??8)<=2,auto:(window.GAME_CFG??{}).light===void 0,levels:(n=>n&&Date.now()-n.t<6048e5?{top:n.top,low:n.low}:{})(Ke.get("level")),onLevel(n){Ke.set("level",{...n,t:Date.now()})},onAim(n,t){ke()&&wr(n,t)},onTap:yv,onPlace(n,t){ke()&&$n(et.S.g)&&xv(n,t)},onPlaceEnd(){li(!0)},onView({off:n,top:t}){Iu&&Np(Iu),Zt("#reset").classList.toggle("show",n&&!!et.room),Kn("#flip",t?"\u062E\u0644\u0641 \u0627\u0644\u0639\u0635\u0627":"\u0645\u0646 \u0641\u0648\u0642")},onSound(n,t,e){Cn.shot(n,t,e)},onEvent(n){n.k==="pot"&&Li&&n.b&&n.b!==8&&(Li={...Li,pots:[...Li.pots,n.b],b:Li.b.map((t,e)=>e===n.b?null:t)},et.hud())}}),Lc=()=>Jn??et.S.g.b[0]??[-.635-.12,0],Pp=()=>{let n=et.S.g.b.map(t=>t&&[...t]);return n[0]=Lc(),n};function wr(n,t){let e=Math.hypot(n,t)||1;Re={...Re,x:n/e,y:t/e},ss(!0),li()}function Ip(n){let t=n*Math.PI/180;wr(Re.x*Math.cos(t)-Re.y*Math.sin(t),Re.x*Math.sin(t)+Re.y*Math.cos(t))}function xv(n,t){let e=et.S.g.b.map(i=>i&&[...i]);e[0]=null,Jn=zo(e,n,t,Pi(et.S.g)),de.moveCue(...Jn),ss(!0),li()}function Tr(){let n=vc(et.S.g,et.S.rule);if(!n)return null;let t=Pp(),e=t[0],i=Go(t,e[0],e[1],Re.x,Re.y),s=n==="eight"?8:Fs.b??i.hit;if(s===null||!t[s])return{b:s,p:Fs.p};let r=Fs.p;if(r===null){let o=i.hit===s?i.n:[t[s][0]-e[0],t[s][1]-e[1]],a=Math.hypot(...o)||1,l=-9;pn.forEach((c,h)=>{let d=c.x-t[s][0],u=c.y-t[s][1],f=Math.hypot(d,u),_=(d*o[0]+u*o[1])/f/a;_>l&&(l=_,r=h)})}return{b:s,p:r}}var Os="";function ss(n){if(!ke())return;let t=et.S.g,e=$n(t),i=Tr(),s=Pp();de.setAim({...Re,p:In,guide:et.S.aim},n),de.setMark({hand:e,kitchen:Pi(t),pockets:!!i,b:i&&et.S.rule==="std"?i.b:null,p:i?.p??null});let r=Go(s,s[0][0],s[0][1],Re.x,Re.y),o=t.t,a=r.hit===null?null:Ci(r.hit),l="";t.ph!=="break"&&a&&((Wo(t)?a==="e":Ds(t,o)?a!=="e":a!==t.grp[o])?l=a==="e"?"\u0627\u0646\u062A\u0628\u0647: \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643\u060C \u0648\u0647\u0630\u0627 \u062E\u0637\u0623":"\u0627\u0646\u062A\u0628\u0647: \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0643":t.ph==="kitchen"&&s[r.hit][0]<=-.635&&r.x<=-.635&&(l="\u0627\u0646\u062A\u0628\u0647: \u0647\u0630\u064A \u0627\u0644\u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u0648\u0644\u0645\u0633\u0647\u0627 \u0645\u0628\u0627\u0634\u0631\u0629 \u062E\u0637\u0623")),l!==Os?(Os=l,et.hud()):Nu()}function yv({ball:n,pocket:t,x:e,y:i}){if(Cn.unlock(),et.voice?.unlock(),!ke())return;let s=vc(et.S.g,et.S.rule);if(t!==null&&s){Fs={...Fs,p:t},ss(!0),li(!0);return}let r=Lc();if(n!==null){let o=et.S.g.b[n];return s==="both"&&(Fs={b:n,p:null}),wr(o[0]-r[0],o[1]-r[1])}Math.hypot(e-r[0],i-r[1])>.08&&wr(e-r[0],i-r[1])}function vv(){let n=et.S.g;if(Fs={b:null,p:null},In=0,Re={...Re,a:0,b:0},Os="",Jn=null,$n(n)){let o=n.b.map(l=>l&&[...l]),a=o[0];o[0]=null,Jn=zo(o,...a&&n.ph==="hand"?a:[-.635-.12,0],Pi(n)),de.moveCue(...Jn)}let t=Lc(),e=n.t,i=null,s=9;for(let o=1;o<16;o++)if(n.b[o]){let a=Ci(o);if(n.ph!=="break"&&(Wo(n)?a==="e":Ds(n,e)?a!=="e":a!==n.grp[e]))continue;let l=Math.hypot(n.b[o][0]-t[0],n.b[o][1]-t[1]);l<s&&(s=l,i=n.b[o])}let r=n.ph==="break"?[.635,0]:i??[.635,0];wr(r[0]-t[0],r[1]-t[1])}var Sp=0,bp=null;function li(n){if(!et.net||!ke())return;let t=performance.now(),e=200-(t-Sp);if(clearTimeout(bp),e>0){bp=setTimeout(()=>li(n),e);return}Sp=t;let i=s=>Math.round(s*1e5)/1e5;et.send("c",{q:Er(),x:i(Re.x),y:i(Re.y),p:i(In),a:i(Re.a),b:i(Re.b),at:Jn&&Jn.map(i),c:Tr()})}setInterval(()=>ke()&&li(!0),3e3);function Mv(n,t){if(n.q!==Er()||et.S.seats[Qo()]?.id!==t||t===et.me||de.busy||![n.x,n.y,n.p,n.a,n.b].every(Number.isFinite))return;let e=!ns;ns={x:n.x,y:n.y,p:Math.min(1,Math.max(0,n.p)),a:n.a,b:n.b,at:Array.isArray(n.at)&&n.at.every(Number.isFinite)?n.at:null,c:n.c},ns.at&&!de.at(0)&&de.moveCue(...ns.at),de.setAim({...ns,guide:et.S.aim},e);let i=n.c&&Number.isInteger(n.c.p)&&n.c.p>=0&&n.c.p<6?n.c:null;de.setMark({hand:!1,kitchen:!1,pockets:!1,p:i?i.p:null,b:i&&et.S.rule==="std"&&n.c.b>0&&n.c.b<16?n.c.b:null}),Nu()}function Sv(){let n=In;if(In=0,Ic(),n<.04||!ke())return ss(!0);let t=Tr(),e=Tc(et.S,{x:Re.x,y:Re.y,v:bv(n),a:Re.a,b:Re.b,at:$n(et.S.g)?Jn:null,call:t});if(!e)return ss(!0);de.setAim({...Re,p:n,guide:"none"},!0),et.commit(e.S)}var bv=n=>.22+(op-.22)*n**1.7;function wv({boot:n}){let t=et.S,e=Er(),i=Zo;if(t.sh&&!t.sh.r){let r=Ec({...t,q:t.q-1,g:{...t.g}},t.sh);t.sh.r=r.r}if(e!==Zo){Zo=e;let[r,o]=i.split(":").map(Number);de.busy&&(de.finish(),Cn.hush()),ns=null,de.setAim(null),de.setMark({hand:!1,kitchen:!1,pockets:!1,b:null,p:null}),!n&&t.sh&&r===t.n&&o===t.q-1?(Li={...wp,b:t.sh.from},de.play(t.sh,{onDone:()=>Tv(e)})):(Li=null,de.place(t.g.b,r!==t.n||t.g.ph==="break"),Jo())}if(wp=t.g,t.e&&Pc!==Pu()&&Lp(n),t.on&&!Eu&&(Eu=!0,et.sheet==="invite"&&!et.backTo&&et.show(null),et.entered&&!n&&(et.toast("\u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629"),Cn.join()),et.mySeat()&&et.entered&&!Ke.get("seen")&&!et.sheet&&et.show("tips"),de.busy||Jo()),et.mySeat()&&t.re.a&&t.re.b&&Bn()){et.S=Mu({...t,seed:t.seed}),Pc="",et.changed(!0);return}!Bn()&&et.sheet==="end"&&et.show(null);let s=Pn();Bn()&&s&&t.re[ji(s)]&&!t.re[s]&&et.sheet===null&&Mp!==t.n&&!de.busy&&(Mp=t.n,et.show("end"))}var wp=null;function Tv(n){if(n!==Er())return;let t=et.S,e=t.sh;Li=null;for(let r=0;r<16;r++){let o=de.at(r),a=e.r.b[r];(!!o!=!!a||o&&Math.hypot(o[0]-a[0],o[1]-a[1])>1e-6)&&Cp++}de.place(t.g.b);let i=e.by===Pn(),s=Bn();if(!s&&et.entered)if(e.foul){Cn.foul();let r=t.g.t===Pn()?"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F "+(Pn()?"\u062E\u0635\u0645\u0643":et.nameOf(ts(t)));et.toast(`\u062E\u0637\u0623: ${Mc(e.foul)}.${t.g.ph==="pick"?"":" "+r+(t.g.ph==="kitchen"?" \u0648\u0631\u0627 \u0627\u0644\u062E\u0637":"")}`,4600)}else e.took?et.toast(i?`\u0635\u0627\u0631\u062A \u0644\u0643 ${$o[e.took]}`:Pn()?`\u0644\u0643 ${$o[t.g.grp[Pn()]]}`:`${$o[e.took]} \u0644\u0640${et.nameOf(ts(t))}`,4e3):e.say&&et.toast(e.say);Jo(),s&&Lp(!1),et.hud()}function Jo(){let n=Er();Zn.k!==n&&(Zn={k:n,at:Date.now(),guess:Zo===""||!et.booted}),de.setCan({aim:ke(),hand:ke()&&$n(et.S.g)}),!et.S.g.b[0]&&Ko()&&de.moveCue(-.635-.12,0);let t=is(),e=n+t;t&&ke()&&Cc!==e&&(Cc=e,vv(),!Au&&et.entered&&et.S.q&&(Cn.turn(),navigator.userActivation?.hasBeenActive&&navigator.vibrate?.([45,60,45]))),t||(Cc=""),Au=t,et.hud()}var Pu=()=>{let n=Bn();return n&&`${et.S.n}:${n.why}`};function Lp(n){let t=Pu();!t||Pc===t||(Pc=t,de.setAim(null),de.setMark({hand:!1,pockets:!1,p:null,b:null}),setTimeout(()=>{if(Pu()===t&&et.entered){let e=Bn(),i=Pn();n||(!i||e.win===i?Cn.win():Cn.lose()),["invite","people","join","guest"].includes(et.sheet)||et.show("end")}},n?0:900))}var Tp=-1;setInterval(()=>{let n=et.S.clock,t=Zt("#clock");if(!et.room||(t.hidden=!n||!et.S.on||!!Bn(),t.hidden))return;let e=Ko()&&!de.busy,i=e?n*1e3-Cu():n*1e3,s=Math.max(0,Math.ceil(i/1e3));if(Kn("#clock",rn(s)),t.classList.toggle("run",e&&is()),t.classList.toggle("low",e&&i<8e3),!e||!et.links||document.hidden&&!is())return;is()&&s<=5&&s!==Tp&&(Tp=s,Cn.tick());let r=et.present(Qo());if(et.mySeat()&&(i<=0&&is()&&!In||i<(r?-7e3:-2500))){let o=et.S.g.t,a=bu(et.S,Lu());a&&(et.commit(a),Cn.foul())}},250);var Ep=0,Ev=()=>{let n=et.S;n.tf&&n.tf===n.q&&Ep!==n.q&&(Ep=n.q,et.toast(`${Mc("time")}. \u0627\u0644\u062F\u0648\u0631 \u0644\u0640${n.g.t===Pn()?"\u0643":et.nameOf(ts(n))}`.replace("\u0644\u0640\u0643","\u0644\u0643"),4200))},Av=n=>`<i class="ball ${n>8?"t":""}" style="--c:${dc(n)}"><span>${n}</span></i>`;function Ap(n){let t=Ru().grp[n],e=t?Ru().pots.filter(i=>Ci(i)===t):[];return t?`<b>${$o[t]}</b>${e.length?`<span class="tray">${e.map(Av).join("")}</span>`:""}`:""}var Rv=n=>{let t=de.view.port,e=pn[n];return t?`${n%3===1?"\u0627\u0644\u0648\u0633\u0637":e.x>0?"\u0627\u0644\u0631\u0643\u0646 \u0641\u0648\u0642":"\u0627\u0644\u0631\u0643\u0646 \u062A\u062D\u062A"} ${e.y>0?"\u064A\u0633\u0627\u0631":"\u064A\u0645\u064A\u0646"}`:`${e.y>0?"\u0641\u0648\u0642":"\u062A\u062D\u062A"} ${n%3===1?"\u0641\u064A \u0627\u0644\u0648\u0633\u0637":e.x>0?"\u064A\u0645\u064A\u0646":"\u064A\u0633\u0627\u0631"}`},Dp="";function Nu(){let n=ke()?Tr():ns?.c,t=Dp;n&&n.p!==null&&n.p!==void 0&&!Os&&(t=`${et.S.rule==="std"&&n.b!==8?n.b?`\u0627\u0644\u0643\u0631\u0629 ${rn(n.b)}`:"\u0628\u062F\u0648\u0646 \u0643\u0631\u0629":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629"} \u0641\u064A \u062C\u064A\u0628 ${Rv(n.p)}${ke()?". \u0627\u0636\u063A\u0637 \u062C\u064A\u0628 \u062B\u0627\u0646\u064A \u0644\u0648 \u062A\u0628\u064A":""}`),Kn("#hint",Os&&ke()?Os:t)}function Cv(){let n=et.S,t=Ru(),e=et.mySeat(),i=Pn(),s=Bn(),r=Qo(),o=is(),a=et.entered&&!e,l=es(),c=i??"a",h=ji(c),d=de.busy,u="",f="",_=et.nameOf(r);if(!et.links)u=et.net?"\u0646\u0648\u0635\u0651\u0644\u0643 \u0628\u0627\u0644\u062C\u0644\u0633\u0629\u2026":"";else if(et.kind==="p"&&a&&!n.on)u="\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026";else if(!n.on)u=l?`\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646\u060C ${rn(et.seatsNow().filter(w=>n.seats[w]).length)} \u0645\u0646 \u0664`:a?"\u0645\u0627 \u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0644\u0644\u062D\u064A\u0646":"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0635\u0627\u062D\u0628\u0643\u2026";else if(d)u=n.sh?.by===i?l?"\u0636\u0631\u0628\u0629 \u0641\u0631\u064A\u0642\u0643":"\u0636\u0631\u0628\u062A\u0643":l||a?"\u0627\u0644\u0643\u0631\u0627\u062A \u062A\u062A\u062D\u0631\u0643":"\u0636\u0631\u0628\u0629 \u062E\u0635\u0645\u0643";else if(s)u=i?s.win===i?l?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":l?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${l?s.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf(s.win+"1")}`,f=Rp[s.why];else if(t.ph==="pick")u=o?"\u0627\u062E\u062A\u0631":`${_} \u064A\u062E\u062A\u0627\u0631`,f=n.sh?.say??"";else{u=o?t.ph==="break"?"\u062F\u0648\u0631\u0643\u060C \u0627\u0643\u0633\u0631":"\u062F\u0648\u0631\u0643":`\u062F\u0648\u0631 ${_}`;let w=i&&t.grp[i];o&&$n(t)?f=Pi(t)?"\u062D\u0637 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u062B\u0645 \u0635\u0648\u0651\u0628 \u0648\u0627\u0636\u0631\u0628":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643: \u0627\u0633\u062D\u0628\u0647\u0627 \u0644\u0644\u0645\u0643\u0627\u0646 \u0627\u0644\u0644\u064A \u062A\u0628\u064A":o&&ts(n)!==e?f=`\u062A\u0644\u0639\u0628 \u0639\u0646 ${et.nameOf(ts(n))} \u0644\u064A\u0646 \u064A\u0631\u062C\u0639`:w?f=Ds(t,i)?"\u062E\u0644\u0651\u0635\u062A \u0645\u062C\u0645\u0648\u0639\u062A\u0643\u060C \u0628\u0627\u0642\u064A \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629":`\u0644\u0643 ${$o[w]}\u060C ${gv(yc(t,i))}`:t.ph!=="break"&&(f="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629: \u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0627\u0644\u0645\u062C\u0645\u0648\u0639\u0629"),a&&(f="\u0623\u0646\u062A \u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646")}Kn("#status",u),Dp=f,document.body.classList.toggle("mine",o),document.body.classList.toggle("can",ke()&&!et.sheet),o||(Os=""),Nu();let M=w=>et.seatsNow().filter(v=>v[0]===w).map(v=>et.chip(v,Ko()&&r===v?"turn":"")).join("");hs("#foeWho",M(h)),hs("#foeSide",Ap(h)),Zt("#mates").hidden=!(l||a),hs("#meWho",l||a?M(c):""),hs("#meSide",Ap(c));let m=Zt("#picks"),g=Du();m.hidden=!g,g&&hs("#picks",Sr[t.pk.k].map(([w,v])=>`<button data-pick="${w}">${v}</button>`).join(""));let x=Zt("#spin");if(x.hidden=!ke(),x.style.setProperty("--a",Re.a),x.style.setProperty("--b",Re.b),de.setCan({aim:ke(),hand:ke()&&$n(n.g)}),Ev(),!d&&Zo){let w=Er()+o;(o!==Au||o&&ke()&&Cc!==w)&&Jo()}}var Iu=null;function Np(n){Iu=n;let t=de.rect(),e=Zt("#pow").style,i=Zt("#fine").style,s=(o,a,l)=>Math.max(a,Math.min(l,o)),r=(t.port?t.h:t.w)/2-t.s*.2;if(Zt("#fine").classList.toggle("h",!t.port),t.port){let o=t.y+t.h/2+t.s*.085,a=r-t.s*.06;Object.assign(e,{top:o+"px",height:a+"px",left:Math.min(innerWidth-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{top:o+"px",height:a+"px",left:Math.max(2,t.x+t.rail-46)+"px",width:"44px"})}else{let o=t.h-t.s*.42;Object.assign(e,{top:t.y+t.s*.21+"px",height:o+"px",left:Math.min(innerWidth-n.col-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{left:t.x+t.w/2+t.s*.085+"px",width:r-t.s*.06+"px",top:(de.view.top?Math.min(innerHeight-46,t.y+t.h-t.rail+2):innerHeight-50)+"px",height:"44px"})}}var Pv=()=>["a","b"].map((n,t)=>({h:`\u0627\u0644\u0641\u0631\u064A\u0642 ${rn(t+1)}`,seats:et.seatsNow().filter(e=>e[0]===n)})),et=Yu({sfx:Cn,title:["\u0628\u0644\u064A\u0627\u0631\u062F\u0648","Billiards"],defaults:{mode:1,rule:"free",clock:0,aim:"long"},fresh:Xo,valid:Sc,merge:vu,stamp:yu,newerPerm:bc,seats:n=>_c[n.mode],groups:Pv,showSeats:()=>es(),twoTeams:es,nameFor:n=>et.S.mode===1?et.mySeat()?"\u062E\u0635\u0645\u0643":n==="a1"?"\u0627\u0644\u0644\u0627\u0639\u0628 \u0661":"\u0627\u0644\u0644\u0627\u0639\u0628 \u0662":"\u0644\u0627\u0639\u0628 "+rn(_c[2].indexOf(n)+1),resumable:n=>n.on&&!qo(n),isOver:()=>!!Bn(),canStart:()=>es()&&["b1","b2"].some(et.present),ruleText:_v,onState:wv,hud:Cv,create:(n,t,e)=>{let i=Xo({...t,sv:1,h:n,seed:Lu()});return i.seats={...i.seats,a1:{id:n,nm:e}},i},keep:()=>Zn,restore(n){n?.k&&(Zn=n)},hiExtra:()=>({tk:Zn.k,el:Cu()}),onHi(n){Zn.guess&&n.tk===Zn.k&&n.el>Cu()&&(Zn.at=Date.now()-Math.min(n.el,12e4),Zn.guess=!1)},onMsg(n,t,e){n==="c"&&Mv(t,e)},onEnter(n){Eu=et.S.on&&n!=="new",(n==="in"||n==="new"||n==="back")&&(de.view.top||de.setTop(!0)),n==="in"&&et.S.on&&!de.busy&&setTimeout(Jo,0)},words:{home:"\u0627\u0644\u0643\u0631\u0629 \u0668\u060C \u0644\u0627\u0639\u0628 \u0636\u062F \u0644\u0627\u0639\u0628 \u0623\u0648 \u0641\u0631\u064A\u0642\u064A\u0646\u060C \u0628\u0631\u0627\u0628\u0637 \u0648\u0627\u062D\u062F\u060C \u0648\u062A\u062A\u0643\u0644\u0645\u0648\u0646 \u0648\u0623\u0646\u062A\u0645 \u062A\u0644\u0639\u0628\u0648\u0646.",pLink:()=>es()?"\u0643\u0644 \u0648\u0627\u062D\u062F \u064A\u062E\u062A\u0627\u0631 \u0641\u0631\u064A\u0642\u0647":"\u0623\u0648\u0644 \u0648\u0627\u062D\u062F \u064A\u0641\u062A\u062D\u0647 \u064A\u0644\u0639\u0628 \u0636\u062F\u0643",gLink:"\u064A\u0634\u0648\u0641\u0648\u0646 \u0627\u0644\u0644\u0639\u0628 \u0648\u064A\u0633\u0645\u0639\u0648\u0646\u0643\u0645\u060C \u0648\u0645\u0627 \u064A\u0644\u0639\u0628\u0648\u0646",start:()=>"\u0627\u0628\u062F\u0623 \u0628\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646 \u0627\u0644\u0645\u0648\u062C\u0648\u062F\u064A\u0646",waits:"\u0647\u0648 \u064A\u0646\u062A\u0638\u0631\u0643 \u0639\u0644\u0649 \u0627\u0644\u0637\u0627\u0648\u0644\u0629."},setup:n=>`${Lr("mode","\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646",[[1,"\u0644\u0627\u0639\u0628 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"],[2,"\u0644\u0627\u0639\u0628\u064A\u0646 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"]],n.mode)}${Lr("rule","\u0627\u0644\u0642\u0627\u0646\u0648\u0646",[["free","\u062D\u0631"],["std","\u0631\u0633\u0645\u064A"]],n.rule)}<p class="sub">${n.rule==="std"?"\u0643\u0644 \u0636\u0631\u0628\u0629 \u062A\u062D\u062F\u062F \u0627\u0644\u0643\u0631\u0629 \u0648\u0627\u0644\u062C\u064A\u0628.":"\u062A\u062D\u062F\u062F \u062C\u064A\u0628 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0628\u0633."}</p>${Lr("clock","\u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629",[[0,"\u0628\u062F\u0648\u0646"],[30,"\u0663\u0660 \u062B\u0627\u0646\u064A\u0629"],[60,"\u0666\u0660 \u062B\u0627\u0646\u064A\u0629"]],n.clock)}${Lr("aim","\u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628",[["long","\u0637\u0648\u064A\u0644"],["short","\u0642\u0635\u064A\u0631"],["none","\u0628\u062F\u0648\u0646"]],n.aim)}`,tips:()=>[["\u0627\u0644\u062A\u0635\u0648\u064A\u0628:","\u0627\u0633\u062D\u0628 \u0623\u0635\u0628\u0639\u0643 \u0641\u064A \u0623\u064A \u0645\u0643\u0627\u0646 \u062D\u0648\u0644 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u0644\u0639\u0635\u0627 \u062A\u0644\u0641 \u0645\u0639\u0643. \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u062F\u0631\u0651\u062C \u0644\u0644\u0636\u0628\u0637 \u0627\u0644\u062F\u0642\u064A\u0642."],["\u0627\u0644\u0642\u0648\u0629:","\u0627\u0633\u062D\u0628 \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u0644\u0648\u0651\u0646 \u0644\u062A\u062D\u062A \u0648\u0627\u0641\u0644\u062A\u0647. \u062A\u0631\u062C\u0651\u0639\u0647 \u0644\u0644\u0628\u062F\u0627\u064A\u0629 \u062A\u0644\u063A\u064A \u0627\u0644\u0636\u0631\u0628\u0629."],["\u0645\u0643\u0627\u0646 \u0627\u0644\u0636\u0631\u0628:","\u0627\u0636\u063A\u0637 \u0635\u0648\u0631\u0629 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u062E\u062A\u0631 \u0648\u064A\u0646 \u062A\u0636\u0631\u0628\u0647\u0627."],["\u0627\u0644\u0641\u0648\u0632:","\u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0644\u0643 \u0627\u0644\u0633\u0627\u062F\u0629 \u0623\u0648 \u0627\u0644\u0645\u062E\u0637\u0637\u0629. \u062E\u0644\u0651\u0635\u0647\u0627\u060C \u062B\u0645 \u062F\u062E\u0651\u0644 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0644\u064A \u062A\u062D\u062F\u062F\u0647."],["\u0627\u0644\u062E\u0637\u0623:","\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062A\u062F\u062E\u0644\u060C \u0623\u0648 \u062A\u0644\u0645\u0633 \u0643\u0631\u0629 \u062E\u0635\u0645\u0643 \u0623\u0648\u0644\u060C \u0623\u0648 \u0645\u0627 \u062A\u0648\u0635\u0644 \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629. \u0648\u0642\u062A\u0647\u0627 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F \u062E\u0635\u0645\u0643."]],sheets:{menu(){let n=Pn(),t=Ko()&&n;return`<h2>\u062E\u064A\u0627\u0631\u0627\u062A</h2><div class="list">${we("invite",et.full()?"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641":"\u0627\u062F\u0639\u064F \u0644\u0627\u0639\u0628\u064A\u0646 \u0623\u0648 \u0636\u064A\u0648\u0641")}${we("people",et.amBoss()?"\u0627\u0644\u062D\u0636\u0648\u0631 \u0648\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0644\u062D\u0636\u0648\u0631")}${we("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}${t?we("quit",br?"\u0645\u062A\u0623\u0643\u062F\u061F \u0627\u0636\u063A\u0637 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0627\u0646\u0633\u062D\u0627\u0628":es()?"\u0627\u0646\u0633\u062D\u0627\u0628 \u0627\u0644\u0641\u0631\u064A\u0642":"\u0627\u0646\u0633\u062D\u0628","danger"):""}${we("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},end(){let n=Bn();if(!n)return"";let t=Pn(),e=es(),i=wc(et.S),[s,r]=t==="b"?[i[1],i[0]]:i,o=e?n.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf(n.win+"1"),a=t?n.win===t?e?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":e?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${o}`,l=n.why==="resign"&&t?n.win===t?e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A \u0627\u0646\u0633\u062D\u0628":"\u062E\u0635\u0645\u0643 \u0627\u0646\u0633\u062D\u0628":"\u0627\u0646\u0633\u062D\u0628\u062A \u0645\u0646 \u0627\u0644\u0644\u0639\u0628\u0629":Rp[n.why],c=et.S.n>1?`<p>\u0627\u0644\u0645\u062C\u0645\u0648\u0639 \u0628\u0639\u062F ${et.S.n===2?"\u0644\u0639\u0628\u062A\u064A\u0646":rn(et.S.n)+(et.S.n>10?" \u0644\u0639\u0628\u0629":" \u0623\u0644\u0639\u0627\u0628")}: ${t?`${e?"\u0641\u0631\u064A\u0642\u0643":"\u0623\u0646\u062A"} ${rn(s)}\u060C ${e?"\u0627\u0644\u062B\u0627\u0646\u064A":"\u062E\u0635\u0645\u0643"} ${rn(r)}`:`${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":et.nameOf("a1")} ${rn(i[0])}\u060C ${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf("b1")} ${rn(i[1])}`}.</p>`:"";return`<h2>${a}</h2><p>${l}.</p>${c}<div class="row">${t?we("again",et.S.re[t]?"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0637\u0631\u0641 \u0627\u0644\u062B\u0627\u0646\u064A\u2026":et.S.re[ji(t)]?"\u064A\u0628\u0648\u0646 \u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629\u060C \u0627\u0628\u062F\u0623":"\u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629","main"):""}${we("close","\u0634\u0641 \u0627\u0644\u0637\u0627\u0648\u0644\u0629")}</div>`}},act:{quit(){if(!br){br=!0,et.show("menu",!0),setTimeout(()=>{br=!1,et.sheet==="menu"&&et.show("menu",!0)},4e3);return}br=!1,et.show(null),et.commit({...et.S,e:{r:"resign",by:Pn()}})},again(){et.commit({...et.S,re:{...et.S.re,[Pn()]:1}}),et.sheet==="end"&&et.show("end",!0)}},onMenu(){if(Bn()&&et.sheet===null)return et.backTo=null,et.show("end"),!0;br=!1},onSheet(){setTimeout(()=>et.hud(),0)},inset(n){let t=n.home,e=Math.min(n.sheet,n.H*.62);de.setInset(n.wide?{t:8,b:8,l:8,r:(t?Math.max(n.sheetW,n.col):n.col)+8}:{t:t?14:n.foe+5,b:t?e+8:n.dock+5,l:7,r:7}),Np(n)}}),Ic=()=>{let n=Zt("#pow");n.style.setProperty("--p",In),Kn("#powN",In?rn(Math.round(In*100)):"\u0627\u0644\u0642\u0648\u0629"),n.setAttribute("aria-valuenow",Math.round(In*100))};Ic();{let n=Zt("#pow"),t=null;n.addEventListener("pointerdown",e=>{ke()&&(Cn.unlock(),n.setPointerCapture(e.pointerId),t={id:e.pointerId,y:e.clientY})}),n.addEventListener("pointermove",e=>{!t||e.pointerId!==t.id||(In=Math.max(0,Math.min(1,(e.clientY-t.y)/(n.offsetHeight*.8))),Ic(),ss(!0),li())}),n.addEventListener("pointerup",e=>{t&&(t=null,Sv())}),n.addEventListener("pointercancel",()=>{t=null,In=0,Ic(),ss(!0),li(!0)})}{let n=Zt("#fine"),t=null,e=0;n.addEventListener("pointerdown",i=>{ke()&&(n.setPointerCapture(i.pointerId),t=[i.clientX,i.clientY])}),n.addEventListener("pointermove",i=>{if(!t)return;let s=n.classList.contains("h"),r=s?i.clientX-t[0]:i.clientY-t[1];t=[i.clientX,i.clientY],e=(e+r)%12,n.style.setProperty("--o",e),Ip(r*.035)});for(let i of["pointerup","pointercancel"])n.addEventListener(i,()=>{t=null,li(!0)})}{let n=Zt("#spinPop"),t=Zt("#spinBall"),e=(o,a)=>{let l=Math.hypot(o,a),c=l>.3?.3/l:1;Re={...Re,a:o*c/.6,b:a*c/.6},i(),ss(!0),li()},i=()=>{t.style.setProperty("--a",Re.a*.6),t.style.setProperty("--b",Re.b*.6);let o=Zt("#spin").style;o.setProperty("--a",Re.a*.6),o.setProperty("--b",Re.b*.6)};Zt("#spin").onclick=()=>{ke()&&(i(),n.hidden=!1)};let s=!1,r=o=>{let a=t.getBoundingClientRect();e((o.clientX-a.left)/a.width-.5,.5-(o.clientY-a.top)/a.height)};t.addEventListener("pointerdown",o=>{s=!0,t.setPointerCapture(o.pointerId),r(o)}),t.addEventListener("pointermove",o=>s&&r(o));for(let o of["pointerup","pointercancel"])t.addEventListener(o,()=>s=!1);Zt("#spinMid").onclick=()=>e(0,0),Zt("#spinOk").onclick=()=>n.hidden=!0,n.addEventListener("click",o=>{o.target===n&&(n.hidden=!0)})}Zt("#picks").onclick=n=>{let t=n.target.closest("[data-pick]")?.dataset.pick;if(!t||!Du())return;let e=Su(et.S,t,Lu());e&&et.commit(e)};Zt("#flip").onclick=()=>{de.setTop(!de.view.top),Ke.set("cue",!de.view.top)};Zt("#reset").onclick=()=>de.resetView();addEventListener("keydown",n=>{if(n.target.tagName!=="INPUT"){if(n.key==="Escape"&&["menu","install","qr","people","tips"].includes(et.sheet))return et.sheet==="tips"?et.ACT.tipsOk():et.ACT.close();ke()&&(n.key==="ArrowLeft"||n.key==="ArrowRight")&&(n.preventDefault(),Ip((n.key==="ArrowLeft"?1:-1)*(n.shiftKey?1:.1)))}});de.place(xc(7),!0);de.setTop(!1,!0);de.start();et.start();window.__game={A:et,stage:de,Q:wu,get S(){return et.S},get me(){return et.me},get links(){return et.links},get drift(){return Cp},get aim(){return Re},get T(){return Zn},mySeat:et.mySeat,boss:et.boss,guests:et.guests,peers:et.peers,canShoot:ke,canPick:Du,mover:Qo,call:Tr,get power(){return In},get spot(){return Jn},get remote(){return ns},aimAt(n,t){let e=Lc();wr(n-e[0],t-e[1])},shoot(n,t,e,i={}){let s=Tc(et.S,{x:n,y:t,v:e,a:0,b:0,at:$n(et.S.g)?Jn:null,call:Tr(),...i});return s&&et.commit(s.S),!!s}};{let n=0,t=window.requestIdleCallback??(i=>setTimeout(i,50)),e=()=>{de.busy||n++>3||(uc(Vo(n,"a").b,{x:1,y:.01*n,v:5+n,a:0,b:0}),setTimeout(()=>t(e),350))};setTimeout(()=>t(e),1500)}})();
