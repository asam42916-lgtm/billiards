(()=>{var Fp=Object.defineProperty;var Op=(n,t)=>{for(var e in t)Fp(n,e,{get:t[e],enumerable:!0})};var Ou="billiards1/",Bu="billiards:";var na=new TextEncoder,ku=new TextDecoder,zu={brokers:["wss://broker.hivemq.com:8884/mqtt","wss://broker.emqx.io:8084/mqtt","wss://test.mosquitto.org:8081/mqtt"],eager:2,ice:[{urls:"stun:stun.l.google.com:19302"},{urls:"stun:stun.cloudflare.com:3478"}]},Bp=n=>/hivemq/.test(n)?45:/mosquitto/.test(n)?14:9,di=(n=10)=>[...crypto.getRandomValues(new Uint8Array(n))].map(t=>"23456789abcdefghjkmnpqrstuvwxyz"[t%31]).join(""),Fc=class{constructor(t,e,{onMsg:i,onUp:s,onDown:r}){Object.assign(this,{url:t,topic:e,onMsg:i,onUp:s,onDown:r}),this.up=!1,this.tries=0,this.dead=!1,this.cap=Bp(t),this.log=[],this.wait=new Map,this.open()}spare(){let t=performance.now();return this.log=this.log.filter(e=>t-e<1080),this.cap-this.log.length}must(t,e,i,s){if(this.up){if(this.spare()>0&&!this.wait.size)return this.pub(e,i,s);this.wait.delete(t),this.wait.set(t,[e,i,s]),this.flow??(this.flow=setTimeout(()=>this.drain(),90))}}drain(){this.flow=null;for(let[t,e]of this.wait){if(this.spare()<=0)break;this.wait.delete(t),this.pub(...e)}this.wait.size&&this.up&&(this.flow=setTimeout(()=>this.drain(),90))}open(){if(this.dead)return;clearTimeout(this.retry);let t;try{t=new WebSocket(this.url,"mqtt")}catch{return this.again()}this.ws=t,t.binaryType="arraybuffer",this.buf=new Uint8Array(0),this.guard=setTimeout(()=>this.up||t.close(),14e3),t.onopen=()=>this.raw(16,[...ea("MQTT"),4,2,0,40,...ea("bil"+di(14))]),t.onmessage=e=>this.feed(new Uint8Array(e.data)),t.onclose=()=>{this.ws===t&&(clearInterval(this.ping),clearTimeout(this.guard),this.wait.clear(),this.up&&(this.up=!1,this.onDown?.()),this.again())},t.onerror=()=>{}}again(){this.dead||(this.retry=setTimeout(()=>this.open(),Math.min(1e3*1.7**this.tries++,15e3)))}kick(){this.dead||(!this.ws||this.ws.readyState>1?(this.tries=0,this.open()):this.up&&this.probe())}probe(){this.pong=!1,this.raw(192,[]),setTimeout(()=>{if(!this.pong&&this.up){let t=this.ws;this.up=!1,this.ws=null;try{t.close()}catch{}this.onDown?.(),this.tries=0,this.open()}},3500)}close(){this.dead=!0,clearInterval(this.ping),clearTimeout(this.retry),clearTimeout(this.guard);try{this.ws?.close()}catch{}}raw(t,e){if(this.ws?.readyState!==1)return;let i=[],s=e.length;do{let o=s%128;s>>=7,s&&(o|=128),i.push(o)}while(s);let r=new Uint8Array(1+i.length+e.length);r[0]=t,r.set(i,1),r.set(e,1+i.length),this.ws.send(r)}pub(t,e,i){if(!this.up)return!1;this.log.push(performance.now());let s=ea(t),r=new Uint8Array(s.length+e.length);return r.set(s),r.set(e,s.length),this.raw(i?49:48,r),!0}feed(t){let e=new Uint8Array(this.buf.length+t.length);e.set(this.buf),e.set(t,this.buf.length);let i=0;for(;e.length-i>=2;){let s=0,r=1,o=i+1,a;do{if(o>=e.length){this.buf=e.slice(i);return}a=e[o++],s+=(a&127)*r,r*=128}while(a&128);if(o+s>e.length)break;this.packet(e[i],e.subarray(o,o+s)),i=o+s}this.buf=e.slice(i)}packet(t,e){let i=t>>4;if(i===2){if(e[1])return this.ws.close();this.raw(130,[0,1,...ea(this.topic+"/#"),0]),this.ping=setInterval(()=>this.raw(192,[]),25e3)}else if(i===9)this.up=!0,this.tries=0,clearTimeout(this.guard),this.onUp?.();else if(i===13)this.pong=!0;else if(i===3){let s=e[0]<<8|e[1];this.pong=!0,this.onMsg(ku.decode(e.subarray(2,2+s)),e.slice(2+s))}}},ea=n=>{let t=na.encode(n);return[t.length>>8,t.length&255,...t]};async function Hu(n,t,{onJson:e,onAudio:i,onLink:s,cfg:r}){let o=async M=>new Uint8Array(await crypto.subtle.digest("SHA-256",na.encode(Bu+M+":"+n))),a=Ou+[...(await o("topic")).slice(0,12)].map(M=>M.toString(16).padStart(2,"0")).join(""),l=await crypto.subtle.importKey("raw",await o("key"),"AES-GCM",!1,["encrypt","decrypt"]),c=async M=>{let v=crypto.getRandomValues(new Uint8Array(12)),R=new Uint8Array(await crypto.subtle.encrypt({name:"AES-GCM",iv:v},l,M)),w=new Uint8Array(12+R.length);return w.set(v),w.set(R,12),w},h=async M=>new Uint8Array(await crypto.subtle.decrypt({name:"AES-GCM",iv:M.slice(0,12)},l,M.slice(12))),d=new Set,u=[];async function f(M,v){let R=M.slice(a.length+1);if(!(R==="a/"+t||R==="a/"+t+"/t"))try{let w=await h(v);if(R[0]==="a")return i?.(w,R.slice(2));let p=JSON.parse(ku.decode(w));if(p.f===t||d.has(p.q))return;d.add(p.q),d.size>400&&d.delete(d.values().next().value),e(p.k,p.d,p.f,p.r)}catch{}}let _=()=>s?.(u.filter(M=>M.up).length),b=M=>u.push(new Fc(M,a,{onMsg:f,onUp:()=>{_(),g.onUp?.()},onDown:_}));function m(M){let v=u.filter(y=>y.up),R=y=>r.brokers.indexOf(y.url),w=[],p=M.filter(y=>y.length);for(;p.length;){let y=v.map(E=>[E,p.filter(A=>A.includes(R(E))).length]).sort((E,A)=>A[1]-E[1]||A[0].cap-E[0].cap)[0];if(!y?.[1])break;w.push(y[0]),p=p.filter(E=>!E.includes(R(y[0])))}return w}let g={get online(){return u.some(M=>M.up)},get brokers(){return u.map((M,v)=>M.up?r.brokers.indexOf(M.url):-1).filter(M=>M>=0)},async send(M,v,R,w){let p=await c(na.encode(JSON.stringify({f:t,q:di(8),k:M,d:v,r:R}))),y=`${a}/${w?M+"/"+R:M}`,E=M==="s"||M==="p"?M:M+di(6);for(let A of u)A.must(E,y,p,!!w)},async low(M,v,R){let w=R.some(y=>!y.length)?u.filter(y=>y.up):m(R);if(!w.some(y=>y.spare()>2))return;let p=await c(na.encode(JSON.stringify({f:t,q:di(8),k:M,d:v,r:M})));for(let y of w)y.spare()>2&&y.pub(`${a}/${M}`,p)},step:M=>m(M).some(v=>v.cap<20)?2:1,async audio(M,v,R){let w=await c(M);for(let p of m(v))p.spare()>1&&p.pub(a+"/a/"+R,w)},kick(){u.forEach(M=>M.kick())},close(){u.forEach(M=>M.close()),clearTimeout(x)}};r.brokers.slice(0,r.eager).forEach(b);let x=setTimeout(()=>{u.filter(M=>M.up).length<Math.min(2,r.brokers.length)&&r.brokers.slice(r.eager).forEach(b)},6e3);return g}var Oc=[];for(let n=0,t=7;n<89;n++)Oc.push(Math.min(32767,Math.round(t))),t=Math.max(t+1,t*1.1);var Gu=[-1,-1,-1,-1,2,4,6,8],ia=(n,t,e)=>n<t?t:n>e?e:n;function kp(n){let t=n[0],e=20,i=new Uint8Array(4+n.length/2);i[0]=t&255,i[1]=t>>8&255,i[2]=e;for(let s=0;s<n.length;s++){let r=n[s]-t,o=0,a=Oc[e],l=a>>3;r<0&&(o=8,r=-r),r>=a&&(o|=4,r-=a,l+=a),r>=a>>1&&(o|=2,r-=a>>1,l+=a>>1),r>=a>>2&&(o|=1,l+=a>>2),t=ia(o&8?t-l:t+l,-32768,32767),e=ia(e+Gu[o&7],0,88),i[4+(s>>1)]|=s&1?o<<4:o}return i}function zp(n){let t=(n[0]|n[1]<<8)<<16>>16,e=n[2],i=new Float32Array((n.length-4)*2);for(let s=0;s<i.length;s++){let r=n[4+(s>>1)]>>(s&1?4:0)&15,o=Oc[e],a=o>>3;r&4&&(a+=o),r&2&&(a+=o>>1),r&1&&(a+=o>>2),t=ia(r&8?t-a:t+a,-32768,32767),e=ia(e+Gu[r&7],0,88),i[s]=t/32768}return i}var Hp=`registerProcessor('tap', class extends AudioWorkletProcessor{constructor(){super();this.o=new Int16Array(1600);this.n=0;this.s=0;this.c=0;this.t=0;this.k=sampleRate/16000}
process(i){const x=i[0][0];if(x)for(let j=0;j<x.length;j++){this.s+=x[j];this.c++;this.t++;if(this.t>=this.k){this.t-=this.k;const v=this.s/this.c;this.s=this.c=0;this.o[this.n++]=Math.max(-1,Math.min(1,v))*32767;if(this.n===1600){this.port.postMessage(this.o.slice());this.n=0}}}return true}})`;function Vu({me:n,canTalk:t,ice:e,send:i,relay:s,step:r=()=>1,onData:o,onChange:a}){let l="all",c=null,h=null,d=null,u=!1,f=null,_=null,b=0,m=0,g=[],x=!1,M=new Map,v=new Map,R=document.createElement("div");R.hidden=!0,document.body.append(R);let w=()=>a?.(),p=X=>l==="all"||X.mate,y=()=>{for(let X of M.values())X.sender?.replaceTrack(d&&p(X)?d:null).catch(()=>{})};function E(){let X=!c;if(c??(c=new(window.AudioContext||window.webkitAudioContext)),c.state!=="running"&&c.resume().catch(()=>{}),X)for(let B of M.values())B.watch();return c}let A=X=>{let B=c.createAnalyser();return B.fftSize=512,X.connect(B),B},C=X=>{if(!X)return 0;let B=new Float32Array(X.fftSize);X.getFloatTimeDomainData(B);let W=0;for(let j of B)W+=j*j;return Math.min(1,Math.sqrt(W/B.length)*7)},F=X=>new Promise(B=>{if(X.iceGatheringState==="complete")return B();let W=setTimeout(B,2200);X.addEventListener("icegatheringstatechange",()=>X.iceGatheringState==="complete"&&(clearTimeout(W),B()))});class H{constructor(B){Object.assign(this,B,{mode:"connecting",pc:null,pid:null,sender:null,answer:null,remote:null,an:null,fails:0,nextT:0,rxLevel:0,rxAt:0,pad:.22,seen:[],dead:!1}),this.start()}start(){if(this.relayOnly){this.mode="relay",U();return}this.offerer?this.connect():this.wait=setTimeout(()=>!this.dead&&this.mode==="connecting"&&this.giveUp(),15e3)}drop(){clearTimeout(this.timer),this.ch=null,this.pc&&(this.pc.onconnectionstatechange=this.pc.ontrack=null,this.pc.close()),this.pc=this.sender=null}end(){this.dead=!0,clearTimeout(this.retry),clearTimeout(this.wait),this.drop(),this.el?.remove(),this.node?.disconnect()}set(B){this.mode!==B&&(this.mode=B,U(),w())}fresh(B){this.drop(),this.pid=B;let W=this.pc=new RTCPeerConnection({iceServers:e});try{let j=W.createDataChannel("g",{negotiated:!0,id:7});j.onopen=()=>{this.pc===W&&(this.ch=j)},j.onclose=()=>{this.ch===j&&(this.ch=null)},j.onmessage=dt=>o?.(this.id,dt.data)}catch{}return W.ontrack=j=>{this.remote=j.streams[0]??new MediaStream([j.track]),this.el||(this.el=Object.assign(document.createElement("audio"),{autoplay:!0}),this.el.setAttribute("playsinline",""),R.append(this.el)),this.el.srcObject=this.remote,this.play(),this.watch()},W.onconnectionstatechange=()=>{if(this.pc!==W)return;let j=W.connectionState;j==="connected"?(clearTimeout(this.timer),this.fails=0,this.set("direct")):j==="failed"?this.giveUp():j==="disconnected"&&(clearTimeout(this.timer),this.timer=setTimeout(()=>this.pc===W&&W.connectionState!=="connected"&&this.giveUp(),4e3))},this.timer=setTimeout(()=>this.pc===W&&W.connectionState!=="connected"&&this.giveUp(),12e3),this.mode!=="relay"&&this.set("connecting"),W}giveUp(){this.drop(),!this.dead&&(this.fails++,this.set("relay"),this.offerer&&(clearTimeout(this.retry),this.retry=setTimeout(()=>!this.dead&&this.mode!=="direct"&&this.connect(),Math.min(15e3*this.fails,6e4))))}async connect(){let B=Math.random().toString(36).slice(2,9),W=this.fresh(B);try{let j=W.addTransceiver("audio",{direction:this.talks?"sendrecv":"sendonly"});if(this.sender=j.sender,d&&p(this)&&await this.sender.replaceTrack(d),await W.setLocalDescription(await W.createOffer()),await F(W),this.pc!==W)return;let dt={k:"offer",id:B,sdp:W.localDescription.sdp};i(this.id,dt);for(let It of[3e3,6500])setTimeout(()=>this.pc===W&&W.signalingState==="have-local-offer"&&i(this.id,dt),It)}catch{this.pc===W&&this.giveUp()}}async signal(B){try{if(B.k==="offer"&&!this.offerer){if(this.pc&&B.id===this.pid){this.answer?.id===this.pid&&i(this.id,this.answer);return}let W=this.fresh(B.id);await W.setRemoteDescription({type:"offer",sdp:B.sdp}),this.said=t();let j=W.getTransceivers()[0];if(this.said?(j.direction="sendrecv",this.sender=j.sender,d&&p(this)&&await this.sender.replaceTrack(d)):j.direction="recvonly",await W.setLocalDescription(await W.createAnswer()),await F(W),this.pc!==W)return;this.answer={k:"answer",id:B.id,sdp:W.localDescription.sdp},i(this.id,this.answer)}else B.k==="again"&&this.offerer?performance.now()-(this.redo??-9e9)>1500&&(this.redo=performance.now(),clearTimeout(this.retry),this.connect()):B.k==="answer"&&this.offerer&&B.id===this.pid&&this.pc?.signalingState==="have-local-offer"&&await this.pc.setRemoteDescription({type:"answer",sdp:B.sdp})}catch{this.giveUp()}}play(){this.el?.play().then(()=>{x&&(x=!1,w())}).catch(B=>{B.name==="NotAllowedError"&&!x&&(x=!0,w())})}watch(){if(!c&&this.remote&&navigator.userActivation?.hasBeenActive)return void E();!c||!this.remote||(this.node?.disconnect(),this.node=c.createMediaStreamSource(this.remote),this.an=A(this.node))}hear(B){if(this.mode==="direct")return;let W=B[3];if(this.seen.includes(W))return;this.seen.push(W),this.seen.length>12&&this.seen.shift();let j=E();if(j.state!=="running"){x||(x=!0,w());return}let dt=zp(B),It=j.createBuffer(1,dt.length,16e3);It.copyToChannel(dt,0);let Z=j.createBufferSource();Z.buffer=It,Z.connect(j.destination);let vt=j.currentTime;this.nextT<vt+.02?((this.nextT?vt-this.nextT:9)<1.2&&(this.pad=Math.min(.6,this.pad+.09)),this.nextT=vt+this.pad):this.pad>.22&&(this.pad-=.002);let Ut=this.nextT-vt;if(Ut>1)return;let Ft=Ut>this.pad+.25?1.12:1;Z.playbackRate.value=Ft,Z.start(this.nextT),this.nextT+=It.duration/Ft;let Ct=0;for(let Wt of dt)Ct+=Wt*Wt;this.rxLevel=Math.min(1,Math.sqrt(Ct/dt.length)*7),this.rxAt=performance.now()}get level(){return this.mode==="direct"?C(this.an):performance.now()-this.rxAt<260?this.rxLevel:0}}function L(X){let B=new Map(X.map(W=>[W.id,W]));for(let[W,j]of M){let dt=B.get(W);!dt||dt.sn!==j.sn||dt.offerer!==j.offerer||dt.talks!==j.talks?(j.end(),M.delete(W),w()):(j.mate!==dt.mate&&(j.mate=dt.mate,y()),j.mine!==dt.mine&&(j.mine=dt.mine,!j.offerer&&j.answer&&j.said!==dt.mine&&i(W,{k:"again"})))}for(let[W,j]of B)if(!M.has(W)){let dt=new H(j);M.set(W,dt);let It=v.get(W);v.delete(W),It&&!dt.offerer&&performance.now()-It.at<12e3&&dt.signal(It.m)}}async function O(X){if(X&&!d){if(!navigator.mediaDevices?.getUserMedia)throw Object.assign(new Error,{name:"Unsupported"});h=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:!0,noiseSuppression:!0,autoGainControl:!0}}),d=h.getAudioTracks()[0],d.onended=()=>{d=null,u=!1,_?.disconnect(),_=null;for(let B of M.values())B.sender?.replaceTrack(null).catch(()=>{});w()},E(),f=A(c.createMediaStreamSource(h)),y()}u=X,d&&(d.enabled=X),U(),w()}let G=()=>t()?[...M.values()].filter(X=>X.mode==="relay"&&p(X)).map(X=>X.id):[];async function U(){if(!(!(u&&d&&G().length)||_))try{E();let X=URL.createObjectURL(new Blob([Hp],{type:"text/javascript"}));if(await c.audioWorklet.addModule(X),URL.revokeObjectURL(X),_||!h)return;_=new AudioWorkletNode(c,"tap",{numberOfOutputs:0}),c.createMediaStreamSource(h).connect(_),_.port.onmessage=B=>{let W=u?G():[];if(!W.length){g=[];return}let j=B.data,dt=0;for(let vt=0;vt<j.length;vt+=4)dt+=j[vt]*j[vt];if(Math.sqrt(dt/(j.length/4))>220&&(b=performance.now()),performance.now()-b<700)g.push(j);else if(g.length)b=-1e9;else return;if(g.length<r(W)&&performance.now()-b<700)return;let It=new Int16Array(g.length*1600);g.forEach((vt,Ut)=>It.set(vt,Ut*1600)),g=[];let Z=kp(It);Z[3]=m=m+1&255,s(Z,W,l)}}catch{_=null}}return{setPeers:L,setMic:O,links:M,get scope(){return l},setScope(X){l!==X&&(l=X,y(),U(),w())},onSignal(X,B){let W=M.get(X);B.k==="offer"&&(!W||W.offerer)?v.set(X,{m:B,at:performance.now()}):W?.signal(B)},onRelay(X,B){M.get(X)?.hear(B)},post(X,B){let W=M.get(X)?.ch;if(W?.readyState!=="open"||W.bufferedAmount>2e5)return!1;try{return W.send(B),!0}catch{return!1}},get micOn(){return u},get blocked(){return x},mode(X){return M.get(X)?.mode},unlock(){E();let X=!1;for(let B of M.values())B.el&&(B.play(),X=!0),B.remote&&!B.an&&B.watch();!X&&x&&(x=!1,w())},level(X){return X===n?u?C(f):0:M.get(X)?.level??0},stats:X=>M.get(X)?.pc?.getStats()}}var Gs=function(n,t){let s=n,r=Pr[t],o=null,a=0,l=null,c=[],h={},d=function(p,y){a=s*4+17,o=(function(E){let A=new Array(E);for(let C=0;C<E;C+=1){A[C]=new Array(E);for(let F=0;F<E;F+=1)A[C][F]=null}return A})(a),u(0,0),u(a-7,0),u(0,a-7),b(),_(),g(p,y),s>=7&&m(p),l==null&&(l=v(s,r,c)),x(l,y)},u=function(p,y){for(let E=-1;E<=7;E+=1)if(!(p+E<=-1||a<=p+E))for(let A=-1;A<=7;A+=1)y+A<=-1||a<=y+A||(0<=E&&E<=6&&(A==0||A==6)||0<=A&&A<=6&&(E==0||E==6)||2<=E&&E<=4&&2<=A&&A<=4?o[p+E][y+A]=!0:o[p+E][y+A]=!1)},f=function(){let p=0,y=0;for(let E=0;E<8;E+=1){d(!0,E);let A=ki.getLostPoint(h);(E==0||p>A)&&(p=A,y=E)}return y},_=function(){for(let p=8;p<a-8;p+=1)o[p][6]==null&&(o[p][6]=p%2==0);for(let p=8;p<a-8;p+=1)o[6][p]==null&&(o[6][p]=p%2==0)},b=function(){let p=ki.getPatternPosition(s);for(let y=0;y<p.length;y+=1)for(let E=0;E<p.length;E+=1){let A=p[y],C=p[E];if(o[A][C]==null)for(let F=-2;F<=2;F+=1)for(let H=-2;H<=2;H+=1)F==-2||F==2||H==-2||H==2||F==0&&H==0?o[A+F][C+H]=!0:o[A+F][C+H]=!1}},m=function(p){let y=ki.getBCHTypeNumber(s);for(let E=0;E<18;E+=1){let A=!p&&(y>>E&1)==1;o[Math.floor(E/3)][E%3+a-8-3]=A}for(let E=0;E<18;E+=1){let A=!p&&(y>>E&1)==1;o[E%3+a-8-3][Math.floor(E/3)]=A}},g=function(p,y){let E=r<<3|y,A=ki.getBCHTypeInfo(E);for(let C=0;C<15;C+=1){let F=!p&&(A>>C&1)==1;C<6?o[C][8]=F:C<8?o[C+1][8]=F:o[a-15+C][8]=F}for(let C=0;C<15;C+=1){let F=!p&&(A>>C&1)==1;C<8?o[8][a-C-1]=F:C<9?o[8][15-C-1+1]=F:o[8][15-C-1]=F}o[a-8][8]=!p},x=function(p,y){let E=-1,A=a-1,C=7,F=0,H=ki.getMaskFunction(y);for(let L=a-1;L>0;L-=2)for(L==6&&(L-=1);;){for(let O=0;O<2;O+=1)if(o[A][L-O]==null){let G=!1;F<p.length&&(G=(p[F]>>>C&1)==1),H(A,L-O)&&(G=!G),o[A][L-O]=G,C-=1,C==-1&&(F+=1,C=7)}if(A+=E,A<0||a<=A){A-=E,E=-E;break}}},M=function(p,y){let E=0,A=0,C=0,F=new Array(y.length),H=new Array(y.length);for(let U=0;U<y.length;U+=1){let X=y[U].dataCount,B=y[U].totalCount-X;A=Math.max(A,X),C=Math.max(C,B),F[U]=new Array(X);for(let It=0;It<F[U].length;It+=1)F[U][It]=255&p.getBuffer()[It+E];E+=X;let W=ki.getErrorCorrectPolynomial(B),dt=Ir(F[U],W.getLength()-1).mod(W);H[U]=new Array(W.getLength()-1);for(let It=0;It<H[U].length;It+=1){let Z=It+dt.getLength()-H[U].length;H[U][It]=Z>=0?dt.getAt(Z):0}}let L=0;for(let U=0;U<y.length;U+=1)L+=y[U].totalCount;let O=new Array(L),G=0;for(let U=0;U<A;U+=1)for(let X=0;X<y.length;X+=1)U<F[X].length&&(O[G]=F[X][U],G+=1);for(let U=0;U<C;U+=1)for(let X=0;X<y.length;X+=1)U<H[X].length&&(O[G]=H[X][U],G+=1);return O},v=function(p,y,E){let A=Wu.getRSBlocks(p,y),C=Xu();for(let H=0;H<E.length;H+=1){let L=E[H];C.put(L.getMode(),4),C.put(L.getLength(),ki.getLengthInBits(L.getMode(),p)),L.write(C)}let F=0;for(let H=0;H<A.length;H+=1)F+=A[H].dataCount;if(C.getLengthInBits()>F*8)throw"code length overflow. ("+C.getLengthInBits()+">"+F*8+")";for(C.getLengthInBits()+4<=F*8&&C.put(0,4);C.getLengthInBits()%8!=0;)C.putBit(!1);for(;!(C.getLengthInBits()>=F*8||(C.put(236,8),C.getLengthInBits()>=F*8));)C.put(17,8);return M(C,A)};h.addData=function(p,y){y=y||"Byte";let E=null;switch(y){case"Numeric":E=Gp(p);break;case"Alphanumeric":E=Vp(p);break;case"Byte":E=Wp(p);break;case"Kanji":E=Xp(p);break;default:throw"mode:"+y}c.push(E),l=null},h.isDark=function(p,y){if(p<0||a<=p||y<0||a<=y)throw p+","+y;return o[p][y]},h.getModuleCount=function(){return a},h.make=function(){if(s<1){let p=1;for(;p<40;p++){let y=Wu.getRSBlocks(p,r),E=Xu();for(let C=0;C<c.length;C++){let F=c[C];E.put(F.getMode(),4),E.put(F.getLength(),ki.getLengthInBits(F.getMode(),p)),F.write(E)}let A=0;for(let C=0;C<y.length;C++)A+=y[C].dataCount;if(E.getLengthInBits()<=A*8)break}s=p}d(!1,f())},h.createTableTag=function(p,y){p=p||2,y=typeof y>"u"?p*4:y;let E="";E+='<table style="',E+=" border-width: 0px; border-style: none;",E+=" border-collapse: collapse;",E+=" padding: 0px; margin: "+y+"px;",E+='">',E+="<tbody>";for(let A=0;A<h.getModuleCount();A+=1){E+="<tr>";for(let C=0;C<h.getModuleCount();C+=1)E+='<td style="',E+=" border-width: 0px; border-style: none;",E+=" border-collapse: collapse;",E+=" padding: 0px; margin: 0px;",E+=" width: "+p+"px;",E+=" height: "+p+"px;",E+=" background-color: ",E+=h.isDark(A,C)?"#000000":"#ffffff",E+=";",E+='"/>';E+="</tr>"}return E+="</tbody>",E+="</table>",E},h.createSvgTag=function(p,y,E,A){let C={};typeof arguments[0]=="object"&&(C=arguments[0],p=C.cellSize,y=C.margin,E=C.alt,A=C.title),p=p||2,y=typeof y>"u"?p*4:y,E=typeof E=="string"?{text:E}:E||{},E.text=E.text||null,E.id=E.text?E.id||"qrcode-description":null,A=typeof A=="string"?{text:A}:A||{},A.text=A.text||null,A.id=A.text?A.id||"qrcode-title":null;let F=h.getModuleCount()*p+y*2,H,L,O,G,U="",X;for(X="l"+p+",0 0,"+p+" -"+p+",0 0,-"+p+"z ",U+='<svg version="1.1" xmlns="http://www.w3.org/2000/svg"',U+=C.scalable?"":' width="'+F+'px" height="'+F+'px"',U+=' viewBox="0 0 '+F+" "+F+'" ',U+=' preserveAspectRatio="xMinYMin meet"',U+=A.text||E.text?' role="img" aria-labelledby="'+R([A.id,E.id].join(" ").trim())+'"':"",U+=">",U+=A.text?'<title id="'+R(A.id)+'">'+R(A.text)+"</title>":"",U+=E.text?'<description id="'+R(E.id)+'">'+R(E.text)+"</description>":"",U+='<rect width="100%" height="100%" fill="white" cx="0" cy="0"/>',U+='<path d="',O=0;O<h.getModuleCount();O+=1)for(G=O*p+y,H=0;H<h.getModuleCount();H+=1)h.isDark(O,H)&&(L=H*p+y,U+="M"+L+","+G+X);return U+='" stroke="transparent" fill="black"/>',U+="</svg>",U},h.createDataURL=function(p,y){p=p||2,y=typeof y>"u"?p*4:y;let E=h.getModuleCount()*p+y*2,A=y,C=E-y;return Zp(E,E,function(F,H){if(A<=F&&F<C&&A<=H&&H<C){let L=Math.floor((F-A)/p),O=Math.floor((H-A)/p);return h.isDark(O,L)?0:1}else return 1})},h.createImgTag=function(p,y,E){p=p||2,y=typeof y>"u"?p*4:y;let A=h.getModuleCount()*p+y*2,C="";return C+="<img",C+=' src="',C+=h.createDataURL(p,y),C+='"',C+=' width="',C+=A,C+='"',C+=' height="',C+=A,C+='"',E&&(C+=' alt="',C+=R(E),C+='"'),C+="/>",C};let R=function(p){let y="";for(let E=0;E<p.length;E+=1){let A=p.charAt(E);switch(A){case"<":y+="&lt;";break;case">":y+="&gt;";break;case"&":y+="&amp;";break;case'"':y+="&quot;";break;default:y+=A;break}}return y},w=function(p){p=typeof p>"u"?2:p;let E=h.getModuleCount()*1+p*2,A=p,C=E-p,F,H,L,O,G,U={"\u2588\u2588":"\u2588","\u2588 ":"\u2580"," \u2588":"\u2584","  ":" "},X={"\u2588\u2588":"\u2580","\u2588 ":"\u2580"," \u2588":" ","  ":" "},B="";for(F=0;F<E;F+=2){for(L=Math.floor((F-A)/1),O=Math.floor((F+1-A)/1),H=0;H<E;H+=1)G="\u2588",A<=H&&H<C&&A<=F&&F<C&&h.isDark(L,Math.floor((H-A)/1))&&(G=" "),A<=H&&H<C&&A<=F+1&&F+1<C&&h.isDark(O,Math.floor((H-A)/1))?G+=" ":G+="\u2588",B+=p<1&&F+1>=C?X[G]:U[G];B+=`
`}return E%2&&p>0?B.substring(0,B.length-E-1)+Array(E+1).join("\u2580"):B.substring(0,B.length-1)};return h.createASCII=function(p,y){if(p=p||1,p<2)return w(y);p-=1,y=typeof y>"u"?p*2:y;let E=h.getModuleCount()*p+y*2,A=y,C=E-y,F,H,L,O,G=Array(p+1).join("\u2588\u2588"),U=Array(p+1).join("  "),X="",B="";for(F=0;F<E;F+=1){for(L=Math.floor((F-A)/p),B="",H=0;H<E;H+=1)O=1,A<=H&&H<C&&A<=F&&F<C&&h.isDark(L,Math.floor((H-A)/p))&&(O=0),B+=O?G:U;for(L=0;L<p;L+=1)X+=B+`
`}return X.substring(0,X.length-1)},h.renderTo2dContext=function(p,y){y=y||2;let E=h.getModuleCount();for(let A=0;A<E;A++)for(let C=0;C<E;C++)p.fillStyle=h.isDark(A,C)?"black":"white",p.fillRect(C*y,A*y,y,y)},h};Gs.stringToBytes=function(n){let t=[];for(let e=0;e<n.length;e+=1){let i=n.charCodeAt(e);t.push(i&255)}return t};Gs.createStringToBytes=function(n,t){let e=(function(){let s=Yp(n),r=function(){let l=s.read();if(l==-1)throw"eof";return l},o=0,a={};for(;;){let l=s.read();if(l==-1)break;let c=r(),h=r(),d=r(),u=String.fromCharCode(l<<8|c),f=h<<8|d;a[u]=f,o+=1}if(o!=t)throw o+" != "+t;return a})(),i=63;return function(s){let r=[];for(let o=0;o<s.length;o+=1){let a=s.charCodeAt(o);if(a<128)r.push(a);else{let l=e[s.charAt(o)];typeof l=="number"?(l&255)==l?r.push(l):(r.push(l>>>8),r.push(l&255)):r.push(i)}}return r}};var cn={MODE_NUMBER:1,MODE_ALPHA_NUM:2,MODE_8BIT_BYTE:4,MODE_KANJI:8},Pr={L:1,M:0,Q:3,H:2},Bi={PATTERN000:0,PATTERN001:1,PATTERN010:2,PATTERN011:3,PATTERN100:4,PATTERN101:5,PATTERN110:6,PATTERN111:7},ki=(function(){let n=[[],[6,18],[6,22],[6,26],[6,30],[6,34],[6,22,38],[6,24,42],[6,26,46],[6,28,50],[6,30,54],[6,32,58],[6,34,62],[6,26,46,66],[6,26,48,70],[6,26,50,74],[6,30,54,78],[6,30,56,82],[6,30,58,86],[6,34,62,90],[6,28,50,72,94],[6,26,50,74,98],[6,30,54,78,102],[6,28,54,80,106],[6,32,58,84,110],[6,30,58,86,114],[6,34,62,90,118],[6,26,50,74,98,122],[6,30,54,78,102,126],[6,26,52,78,104,130],[6,30,56,82,108,134],[6,34,60,86,112,138],[6,30,58,86,114,142],[6,34,62,90,118,146],[6,30,54,78,102,126,150],[6,24,50,76,102,128,154],[6,28,54,80,106,132,158],[6,32,58,84,110,136,162],[6,26,54,82,110,138,166],[6,30,58,86,114,142,170]],t=1335,e=7973,i=21522,s={},r=function(o){let a=0;for(;o!=0;)a+=1,o>>>=1;return a};return s.getBCHTypeInfo=function(o){let a=o<<10;for(;r(a)-r(t)>=0;)a^=t<<r(a)-r(t);return(o<<10|a)^i},s.getBCHTypeNumber=function(o){let a=o<<12;for(;r(a)-r(e)>=0;)a^=e<<r(a)-r(e);return o<<12|a},s.getPatternPosition=function(o){return n[o-1]},s.getMaskFunction=function(o){switch(o){case Bi.PATTERN000:return function(a,l){return(a+l)%2==0};case Bi.PATTERN001:return function(a,l){return a%2==0};case Bi.PATTERN010:return function(a,l){return l%3==0};case Bi.PATTERN011:return function(a,l){return(a+l)%3==0};case Bi.PATTERN100:return function(a,l){return(Math.floor(a/2)+Math.floor(l/3))%2==0};case Bi.PATTERN101:return function(a,l){return a*l%2+a*l%3==0};case Bi.PATTERN110:return function(a,l){return(a*l%2+a*l%3)%2==0};case Bi.PATTERN111:return function(a,l){return(a*l%3+(a+l)%2)%2==0};default:throw"bad maskPattern:"+o}},s.getErrorCorrectPolynomial=function(o){let a=Ir([1],0);for(let l=0;l<o;l+=1)a=a.multiply(Ir([1,zi.gexp(l)],0));return a},s.getLengthInBits=function(o,a){if(1<=a&&a<10)switch(o){case cn.MODE_NUMBER:return 10;case cn.MODE_ALPHA_NUM:return 9;case cn.MODE_8BIT_BYTE:return 8;case cn.MODE_KANJI:return 8;default:throw"mode:"+o}else if(a<27)switch(o){case cn.MODE_NUMBER:return 12;case cn.MODE_ALPHA_NUM:return 11;case cn.MODE_8BIT_BYTE:return 16;case cn.MODE_KANJI:return 10;default:throw"mode:"+o}else if(a<41)switch(o){case cn.MODE_NUMBER:return 14;case cn.MODE_ALPHA_NUM:return 13;case cn.MODE_8BIT_BYTE:return 16;case cn.MODE_KANJI:return 12;default:throw"mode:"+o}else throw"type:"+a},s.getLostPoint=function(o){let a=o.getModuleCount(),l=0;for(let d=0;d<a;d+=1)for(let u=0;u<a;u+=1){let f=0,_=o.isDark(d,u);for(let b=-1;b<=1;b+=1)if(!(d+b<0||a<=d+b))for(let m=-1;m<=1;m+=1)u+m<0||a<=u+m||b==0&&m==0||_==o.isDark(d+b,u+m)&&(f+=1);f>5&&(l+=3+f-5)}for(let d=0;d<a-1;d+=1)for(let u=0;u<a-1;u+=1){let f=0;o.isDark(d,u)&&(f+=1),o.isDark(d+1,u)&&(f+=1),o.isDark(d,u+1)&&(f+=1),o.isDark(d+1,u+1)&&(f+=1),(f==0||f==4)&&(l+=3)}for(let d=0;d<a;d+=1)for(let u=0;u<a-6;u+=1)o.isDark(d,u)&&!o.isDark(d,u+1)&&o.isDark(d,u+2)&&o.isDark(d,u+3)&&o.isDark(d,u+4)&&!o.isDark(d,u+5)&&o.isDark(d,u+6)&&(l+=40);for(let d=0;d<a;d+=1)for(let u=0;u<a-6;u+=1)o.isDark(u,d)&&!o.isDark(u+1,d)&&o.isDark(u+2,d)&&o.isDark(u+3,d)&&o.isDark(u+4,d)&&!o.isDark(u+5,d)&&o.isDark(u+6,d)&&(l+=40);let c=0;for(let d=0;d<a;d+=1)for(let u=0;u<a;u+=1)o.isDark(u,d)&&(c+=1);let h=Math.abs(100*c/a/a-50)/5;return l+=h*10,l},s})(),zi=(function(){let n=new Array(256),t=new Array(256);for(let i=0;i<8;i+=1)n[i]=1<<i;for(let i=8;i<256;i+=1)n[i]=n[i-4]^n[i-5]^n[i-6]^n[i-8];for(let i=0;i<255;i+=1)t[n[i]]=i;let e={};return e.glog=function(i){if(i<1)throw"glog("+i+")";return t[i]},e.gexp=function(i){for(;i<0;)i+=255;for(;i>=256;)i-=255;return n[i]},e})(),Ir=function(n,t){if(typeof n.length>"u")throw n.length+"/"+t;let e=(function(){let s=0;for(;s<n.length&&n[s]==0;)s+=1;let r=new Array(n.length-s+t);for(let o=0;o<n.length-s;o+=1)r[o]=n[o+s];return r})(),i={};return i.getAt=function(s){return e[s]},i.getLength=function(){return e.length},i.multiply=function(s){let r=new Array(i.getLength()+s.getLength()-1);for(let o=0;o<i.getLength();o+=1)for(let a=0;a<s.getLength();a+=1)r[o+a]^=zi.gexp(zi.glog(i.getAt(o))+zi.glog(s.getAt(a)));return Ir(r,0)},i.mod=function(s){if(i.getLength()-s.getLength()<0)return i;let r=zi.glog(i.getAt(0))-zi.glog(s.getAt(0)),o=new Array(i.getLength());for(let a=0;a<i.getLength();a+=1)o[a]=i.getAt(a);for(let a=0;a<s.getLength();a+=1)o[a]^=zi.gexp(zi.glog(s.getAt(a))+r);return Ir(o,0).mod(s)},i},Wu=(function(){let n=[[1,26,19],[1,26,16],[1,26,13],[1,26,9],[1,44,34],[1,44,28],[1,44,22],[1,44,16],[1,70,55],[1,70,44],[2,35,17],[2,35,13],[1,100,80],[2,50,32],[2,50,24],[4,25,9],[1,134,108],[2,67,43],[2,33,15,2,34,16],[2,33,11,2,34,12],[2,86,68],[4,43,27],[4,43,19],[4,43,15],[2,98,78],[4,49,31],[2,32,14,4,33,15],[4,39,13,1,40,14],[2,121,97],[2,60,38,2,61,39],[4,40,18,2,41,19],[4,40,14,2,41,15],[2,146,116],[3,58,36,2,59,37],[4,36,16,4,37,17],[4,36,12,4,37,13],[2,86,68,2,87,69],[4,69,43,1,70,44],[6,43,19,2,44,20],[6,43,15,2,44,16],[4,101,81],[1,80,50,4,81,51],[4,50,22,4,51,23],[3,36,12,8,37,13],[2,116,92,2,117,93],[6,58,36,2,59,37],[4,46,20,6,47,21],[7,42,14,4,43,15],[4,133,107],[8,59,37,1,60,38],[8,44,20,4,45,21],[12,33,11,4,34,12],[3,145,115,1,146,116],[4,64,40,5,65,41],[11,36,16,5,37,17],[11,36,12,5,37,13],[5,109,87,1,110,88],[5,65,41,5,66,42],[5,54,24,7,55,25],[11,36,12,7,37,13],[5,122,98,1,123,99],[7,73,45,3,74,46],[15,43,19,2,44,20],[3,45,15,13,46,16],[1,135,107,5,136,108],[10,74,46,1,75,47],[1,50,22,15,51,23],[2,42,14,17,43,15],[5,150,120,1,151,121],[9,69,43,4,70,44],[17,50,22,1,51,23],[2,42,14,19,43,15],[3,141,113,4,142,114],[3,70,44,11,71,45],[17,47,21,4,48,22],[9,39,13,16,40,14],[3,135,107,5,136,108],[3,67,41,13,68,42],[15,54,24,5,55,25],[15,43,15,10,44,16],[4,144,116,4,145,117],[17,68,42],[17,50,22,6,51,23],[19,46,16,6,47,17],[2,139,111,7,140,112],[17,74,46],[7,54,24,16,55,25],[34,37,13],[4,151,121,5,152,122],[4,75,47,14,76,48],[11,54,24,14,55,25],[16,45,15,14,46,16],[6,147,117,4,148,118],[6,73,45,14,74,46],[11,54,24,16,55,25],[30,46,16,2,47,17],[8,132,106,4,133,107],[8,75,47,13,76,48],[7,54,24,22,55,25],[22,45,15,13,46,16],[10,142,114,2,143,115],[19,74,46,4,75,47],[28,50,22,6,51,23],[33,46,16,4,47,17],[8,152,122,4,153,123],[22,73,45,3,74,46],[8,53,23,26,54,24],[12,45,15,28,46,16],[3,147,117,10,148,118],[3,73,45,23,74,46],[4,54,24,31,55,25],[11,45,15,31,46,16],[7,146,116,7,147,117],[21,73,45,7,74,46],[1,53,23,37,54,24],[19,45,15,26,46,16],[5,145,115,10,146,116],[19,75,47,10,76,48],[15,54,24,25,55,25],[23,45,15,25,46,16],[13,145,115,3,146,116],[2,74,46,29,75,47],[42,54,24,1,55,25],[23,45,15,28,46,16],[17,145,115],[10,74,46,23,75,47],[10,54,24,35,55,25],[19,45,15,35,46,16],[17,145,115,1,146,116],[14,74,46,21,75,47],[29,54,24,19,55,25],[11,45,15,46,46,16],[13,145,115,6,146,116],[14,74,46,23,75,47],[44,54,24,7,55,25],[59,46,16,1,47,17],[12,151,121,7,152,122],[12,75,47,26,76,48],[39,54,24,14,55,25],[22,45,15,41,46,16],[6,151,121,14,152,122],[6,75,47,34,76,48],[46,54,24,10,55,25],[2,45,15,64,46,16],[17,152,122,4,153,123],[29,74,46,14,75,47],[49,54,24,10,55,25],[24,45,15,46,46,16],[4,152,122,18,153,123],[13,74,46,32,75,47],[48,54,24,14,55,25],[42,45,15,32,46,16],[20,147,117,4,148,118],[40,75,47,7,76,48],[43,54,24,22,55,25],[10,45,15,67,46,16],[19,148,118,6,149,119],[18,75,47,31,76,48],[34,54,24,34,55,25],[20,45,15,61,46,16]],t=function(s,r){let o={};return o.totalCount=s,o.dataCount=r,o},e={},i=function(s,r){switch(r){case Pr.L:return n[(s-1)*4+0];case Pr.M:return n[(s-1)*4+1];case Pr.Q:return n[(s-1)*4+2];case Pr.H:return n[(s-1)*4+3];default:return}};return e.getRSBlocks=function(s,r){let o=i(s,r);if(typeof o>"u")throw"bad rs block @ typeNumber:"+s+"/errorCorrectionLevel:"+r;let a=o.length/3,l=[];for(let c=0;c<a;c+=1){let h=o[c*3+0],d=o[c*3+1],u=o[c*3+2];for(let f=0;f<h;f+=1)l.push(t(d,u))}return l},e})(),Xu=function(){let n=[],t=0,e={};return e.getBuffer=function(){return n},e.getAt=function(i){let s=Math.floor(i/8);return(n[s]>>>7-i%8&1)==1},e.put=function(i,s){for(let r=0;r<s;r+=1)e.putBit((i>>>s-r-1&1)==1)},e.getLengthInBits=function(){return t},e.putBit=function(i){let s=Math.floor(t/8);n.length<=s&&n.push(0),i&&(n[s]|=128>>>t%8),t+=1},e},Gp=function(n){let t=cn.MODE_NUMBER,e=n,i={};i.getMode=function(){return t},i.getLength=function(o){return e.length},i.write=function(o){let a=e,l=0;for(;l+2<a.length;)o.put(s(a.substring(l,l+3)),10),l+=3;l<a.length&&(a.length-l==1?o.put(s(a.substring(l,l+1)),4):a.length-l==2&&o.put(s(a.substring(l,l+2)),7))};let s=function(o){let a=0;for(let l=0;l<o.length;l+=1)a=a*10+r(o.charAt(l));return a},r=function(o){if("0"<=o&&o<="9")return o.charCodeAt(0)-48;throw"illegal char :"+o};return i},Vp=function(n){let t=cn.MODE_ALPHA_NUM,e=n,i={};i.getMode=function(){return t},i.getLength=function(r){return e.length},i.write=function(r){let o=e,a=0;for(;a+1<o.length;)r.put(s(o.charAt(a))*45+s(o.charAt(a+1)),11),a+=2;a<o.length&&r.put(s(o.charAt(a)),6)};let s=function(r){if("0"<=r&&r<="9")return r.charCodeAt(0)-48;if("A"<=r&&r<="Z")return r.charCodeAt(0)-65+10;switch(r){case" ":return 36;case"$":return 37;case"%":return 38;case"*":return 39;case"+":return 40;case"-":return 41;case".":return 42;case"/":return 43;case":":return 44;default:throw"illegal char :"+r}};return i},Wp=function(n){let t=cn.MODE_8BIT_BYTE,e=n,i=Gs.stringToBytes(n),s={};return s.getMode=function(){return t},s.getLength=function(r){return i.length},s.write=function(r){for(let o=0;o<i.length;o+=1)r.put(i[o],8)},s},Xp=function(n){let t=cn.MODE_KANJI,e=n,i=Gs.stringToBytes;(function(o,a){let l=i(o);if(l.length!=2||(l[0]<<8|l[1])!=a)throw"sjis not supported."})("\u53CB",38726);let s=i(n),r={};return r.getMode=function(){return t},r.getLength=function(o){return~~(s.length/2)},r.write=function(o){let a=s,l=0;for(;l+1<a.length;){let c=(255&a[l])<<8|255&a[l+1];if(33088<=c&&c<=40956)c-=33088;else if(57408<=c&&c<=60351)c-=49472;else throw"illegal char at "+(l+1)+"/"+c;c=(c>>>8&255)*192+(c&255),o.put(c,13),l+=2}if(l<a.length)throw"illegal char at "+(l+1)},r},qu=function(){let n=[],t={};return t.writeByte=function(e){n.push(e&255)},t.writeShort=function(e){t.writeByte(e),t.writeByte(e>>>8)},t.writeBytes=function(e,i,s){i=i||0,s=s||e.length;for(let r=0;r<s;r+=1)t.writeByte(e[r+i])},t.writeString=function(e){for(let i=0;i<e.length;i+=1)t.writeByte(e.charCodeAt(i))},t.toByteArray=function(){return n},t.toString=function(){let e="";e+="[";for(let i=0;i<n.length;i+=1)i>0&&(e+=","),e+=n[i];return e+="]",e},t},qp=function(){let n=0,t=0,e=0,i="",s={},r=function(a){i+=String.fromCharCode(o(a&63))},o=function(a){if(a<0)throw"n:"+a;if(a<26)return 65+a;if(a<52)return 97+(a-26);if(a<62)return 48+(a-52);if(a==62)return 43;if(a==63)return 47;throw"n:"+a};return s.writeByte=function(a){for(n=n<<8|a&255,t+=8,e+=1;t>=6;)r(n>>>t-6),t-=6},s.flush=function(){if(t>0&&(r(n<<6-t),n=0,t=0),e%3!=0){let a=3-e%3;for(let l=0;l<a;l+=1)i+="="}},s.toString=function(){return i},s},Yp=function(n){let t=n,e=0,i=0,s=0,r={};r.read=function(){for(;s<8;){if(e>=t.length){if(s==0)return-1;throw"unexpected end of file./"+s}let l=t.charAt(e);if(e+=1,l=="=")return s=0,-1;if(l.match(/^\s$/))continue;i=i<<6|o(l.charCodeAt(0)),s+=6}let a=i>>>s-8&255;return s-=8,a};let o=function(a){if(65<=a&&a<=90)return a-65;if(97<=a&&a<=122)return a-97+26;if(48<=a&&a<=57)return a-48+52;if(a==43)return 62;if(a==47)return 63;throw"c:"+a};return r},$p=function(n,t){let e=n,i=t,s=new Array(n*t),r={};r.setPixel=function(c,h,d){s[h*e+c]=d},r.write=function(c){c.writeString("GIF87a"),c.writeShort(e),c.writeShort(i),c.writeByte(128),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(0),c.writeByte(255),c.writeByte(255),c.writeByte(255),c.writeString(","),c.writeShort(0),c.writeShort(0),c.writeShort(e),c.writeShort(i),c.writeByte(0);let h=2,d=a(h);c.writeByte(h);let u=0;for(;d.length-u>255;)c.writeByte(255),c.writeBytes(d,u,255),u+=255;c.writeByte(d.length-u),c.writeBytes(d,u,d.length-u),c.writeByte(0),c.writeString(";")};let o=function(c){let h=c,d=0,u=0,f={};return f.write=function(_,b){if(_>>>b)throw"length over";for(;d+b>=8;)h.writeByte(255&(_<<d|u)),b-=8-d,_>>>=8-d,u=0,d=0;u=_<<d|u,d=d+b},f.flush=function(){d>0&&h.writeByte(u)},f},a=function(c){let h=1<<c,d=(1<<c)+1,u=c+1,f=l();for(let x=0;x<h;x+=1)f.add(String.fromCharCode(x));f.add(String.fromCharCode(h)),f.add(String.fromCharCode(d));let _=qu(),b=o(_);b.write(h,u);let m=0,g=String.fromCharCode(s[m]);for(m+=1;m<s.length;){let x=String.fromCharCode(s[m]);m+=1,f.contains(g+x)?g=g+x:(b.write(f.indexOf(g),u),f.size()<4095&&(f.size()==1<<u&&(u+=1),f.add(g+x)),g=x)}return b.write(f.indexOf(g),u),b.write(d,u),b.flush(),_.toByteArray()},l=function(){let c={},h=0,d={};return d.add=function(u){if(d.contains(u))throw"dup key:"+u;c[u]=h,h+=1},d.size=function(){return h},d.indexOf=function(u){return c[u]},d.contains=function(u){return typeof c[u]<"u"},d};return r},Zp=function(n,t,e){let i=$p(n,t);for(let a=0;a<t;a+=1)for(let l=0;l<n;l+=1)i.setPixel(l,a,e(l,a));let s=qu();i.write(s);let r=qp(),o=s.toByteArray();for(let a=0;a<o.length;a+=1)r.writeByte(o[a]);return r.flush(),"data:image/gif;base64,"+r},Yu=Gs,Bv=Gs.stringToBytes;var jt=n=>document.querySelector(n),mi=n=>String(n).replace(/[&<>"']/g,t=>`&#${t.charCodeAt(0)};`),hn=n=>String(n).replace(/\d/g,t=>"\u0660\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669"[t]),ra=n=>String(n??"").replace(/[\u0000-\u001f‪-‮⁦-⁩<>]/g,"").replace(/\s+/g," ").trim().slice(0,14),Ee=(n,t,e="")=>`<button id="${n}" class="${e}">${t}</button>`,Dr=(n,t,e,i)=>`<fieldset class="pickone"><legend>${t}</legend><div class="seg" style="--n:${e.length}">${e.map(([s,r])=>`<button role="radio" aria-checked="${i===s}" data-set="${n}" data-v="${s}">${r}</button>`).join("")}</div></fieldset>`,ti=(n,t)=>{let e=jt(n);e&&e.textContent!==t&&(e.textContent=t)},fs=(n,t)=>{let e=jt(n);e&&e._h!==t&&(e._h=t,e.innerHTML=t)},Lr={get(n){try{return localStorage.getItem(n)}catch{return null}},set(n,t){try{localStorage.setItem(n,t)}catch{}}},oa=n=>{try{return JSON.parse(n)}catch{return null}},nn={get:n=>oa(Lr.get("bil:"+n)),set(n,t){Lr.set("bil:"+n,JSON.stringify(t))},del(n){try{localStorage.removeItem("bil:"+n)}catch{}}},Jp=()=>{for(let n of["store:nm","shz:nm"]){let t=Lr.get(n);if(t){let e=oa(t);return ra(typeof e=="string"?e:e===null?t:"")}}return""},sa={get(n){try{return sessionStorage.getItem("bil:"+n)}catch{return null}},set(n,t){try{sessionStorage.setItem("bil:"+n,t)}catch{}}},Bc=6048e5,Kp=6,Qp=8,jp="https://asam42916-lgtm.github.io/store/games.json",tm=(document.currentScript?.src.match(/v=(\w+)/)??[])[1];function $u(n){let t={...zu,...window.GAME_CFG||{}},e=n.sfx,i=document.title,s={S:null,cfg:t,room:null,me:null,kind:"p",want:null,entered:!1,myName:Jp(),opt:{...n.defaults,...nn.get("opt")},links:0,voice:null,net:null,peers:new Map,sheet:null,backTo:null,bornAt:1/0,booted:!1,sn:di(6)};s.S=n.fresh();let{peers:r}=s,o=()=>n.seats(s.S),a=D=>o().find(J=>s.S.seats[J]?.id===D)??null,l=()=>s.me&&a(s.me),c=D=>{if(D===s.me)return!0;let J=r.get(D);return!!J&&performance.now()-J.at<17e3},h=D=>!!s.S.seats[D]&&c(s.S.seats[D].id),d=()=>s.S.h&&c(s.S.h)&&a(s.S.h)?s.S.h:s.S.seats[o().find(h)]?.id??null,u=()=>s.entered&&!!s.me&&d()===s.me&&(s.S.h===s.me||performance.now()-s.bornAt>12e3),f=new Map,_=D=>c(D)?(f.delete(D),0):(f.has(D)||f.set(D,performance.now()),performance.now()-f.get(D)),b=()=>o().every(D=>s.S.seats[D]),m=()=>[...r].filter(([D,J])=>J.in&&c(D)&&!a(D)).map(([D])=>D).sort(),g=D=>s.S.seats[D]?.nm||(D===l()?"\u0623\u0646\u062A":n.nameFor(D)),x=D=>{let J=a(D);return J?g(J):r.get(D)?.nm||"\u0636\u064A\u0641"},M=D=>!s.S.seats[D]||s.S.seats[D].id!==s.me&&_(s.S.seats[D].id)>25e3,v=()=>location.origin+location.pathname,R=()=>v()+"#"+s.room,w=()=>v()+"#g-"+s.room,p=()=>s.kind==="p"&&!l()&&!y(s.me),y=D=>s.S.pm.mute.includes(D),E=D=>!y(D)&&(!!a(D)||s.S.pm.open&&s.S.pm.ok.includes(D));function A(D){u()&&(s.S={...s.S,pm:{...s.S.pm,...D,v:s.S.pm.v+1}},L(!0),Ft(!0))}function C(){if(!u()||!s.S.pm.open)return;let D=m(),J=Math.max(0,Qp-o().filter(gt=>s.S.seats[gt]&&!n.isBot?.(gt)).length),rt=[...s.S.pm.ok.filter(gt=>D.includes(gt)&&!y(gt)),...D.filter(gt=>!s.S.pm.ok.includes(gt)&&!y(gt))].slice(0,J);rt.join()!==s.S.pm.ok.join()&&A({ok:rt})}let F=(D,J)=>A({mute:J?[...new Set([...s.S.pm.mute,D])].slice(-60):s.S.pm.mute.filter(rt=>rt!==D)});function H(){if(!s.room)return;let D=nn.get("room:"+s.room)??{},J=(D.ids??[]).filter(rt=>rt.id!==s.me);J.push({id:s.me,kind:s.kind,in:s.entered}),nn.set("room:"+s.room,{ids:J.slice(-6),S:s.S,X:n.keep?.(),t:Date.now()})}function L(D){let J=!s.booted;s.booted=!0,n.onState({local:D,boot:J}),H(),D&&(G(),X()),["end","join","invite","people"].includes(s.sheet)&&tt(s.sheet,!0),ct(),Pe()}let O=0,G=()=>{s.net&&l()&&(O=performance.now(),B("s",s.S),s.net.send("s",s.S,l(),!0))},U=null;function X(D=0){clearTimeout(U);let J=n.stamp(s.S);U=setTimeout(()=>{J!==n.stamp(s.S)||!s.net||!l()||![...r].some(([rt,gt])=>gt.in&&c(rt)&&gt.v!==J)||(G(),D<5&&X(D+1))},[650,1100,1800,3e3,4e3,6e3][D])}let B=(D,J)=>{let rt=[],gt=JSON.stringify({k:D,d:J});for(let[Qt,ne]of r)ne.in&&c(Qt)&&!s.voice?.post(Qt,gt)&&rt.push(ne.br);return rt},W=(D,J)=>{let rt=B(D,J);rt.length&&s.net?.low(D,J,rt)},j=(D,J)=>{let rt=oa(J);rt&&(rt.k==="s"?Ct("s",rt.d,D):r.has(D)&&rt.k!=="p"&&rt.k!=="x"&&n.onMsg?.(rt.k,rt.d,D))};function dt(D){s.S=D,L(!0)}function It(D,J){s.S={...s.S,seats:{...s.S.seats,...D},sv:s.S.sv+1},s.S.on=s.S.on||!!J||!n.manualStart&&b(),L(!0)}function Z(D,J){if(!u()||J.k!=="p"||!J.in)return;let rt=a(D),gt=ra(J.nm);if(rt){s.S.seats[rt].nm!==gt&&It({[rt]:{id:D,nm:gt}});return}let Qt=o().filter(Oe=>!s.S.seats[Oe]),ne=o().filter(Oe=>s.S.seats[Oe]&&s.S.seats[Oe].id!==s.me&&_(s.S.seats[Oe].id)>25e3),Yt=Qt.includes(J.want)||ne.includes(J.want)?J.want:Qt[0]??ne[0];Yt&&It({[Yt]:{id:D,nm:gt}})}function vt(D){l()||!M(D)||(s.kind="p",s.want=D,H(),ft("\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026"),Ft(!0),Pe())}let Ut=0;function Ft(D){let J=performance.now();!s.net||!D&&J-Ut<900||(Ut=J,s.net.send("p",{k:s.kind,in:s.entered,nm:s.myName,want:s.want,sn:s.sn,mic:!!s.voice?.micOn,sc:s.voice?.scope,v:n.stamp(s.S),br:s.net.brokers,pm:u()?s.S.pm:void 0,...n.hiExtra?.()},"p"))}function Ct(D,J,rt){if(D==="s"){let Yt=n.stamp(s.S),Oe=n.merge(s.S,J);if(n.stamp(Oe)!==Yt||JSON.stringify(Oe)!==JSON.stringify(s.S)){let $e=n.stamp(Oe)!==Yt;s.S=Oe,L(!1),$e&&s.entered&&setTimeout(()=>Ft(!0),30)}return}if(D==="x"){J.to===s.me&&(J.k==="app"?n.onMsg?.("x",J,rt):fe().onSignal(rt,J));return}if(D!=="p")return n.onMsg?.(D,J,rt);if(J.bye)return r.delete(rt),Wt();let gt=c(rt),Qt={k:J.k==="v"?"v":"p",in:!!J.in,nm:ra(J.nm),want:J.want,mic:!!J.mic,sn:J.sn,br:Array.isArray(J.br)?J.br:[],sc:J.sc==="team"?"team":"all",v:J.v,at:performance.now()},ne=s.entered&&Qt.in&&!r.get(rt)?.in&&Qt.k==="v";if(J.pm){let Yt=n.newerPerm(s.S.pm,J.pm);Yt!==s.S.pm&&Yt.v!==s.S.pm.v&&(s.S={...s.S,pm:Yt},L(!1))}n.onHi?.(J,rt),r.set(rt,Qt),f.delete(rt),Z(rt,Qt),C(),gt||Ft(!0),ne&&l()&&ft((Qt.nm||"\u0636\u064A\u0641")+" \u062D\u0636\u0631"),J.v!==n.stamp(s.S)&&l()&&performance.now()-O>700&&G(),Wt()}function Wt(){ct(),Pe(),["join","guest","invite","people"].includes(s.sheet)&&tt(s.sheet,!0)}let ve=!1,Jt=()=>!!n.twoTeams?.(),ce=D=>{let J=a(D),rt=l();return!!J&&!!rt&&J!==rt&&J[0]===rt[0]};function fe(){return s.voice??(s.voice=Vu({me:s.me,canTalk:()=>E(s.me),ice:t.ice,send:(D,J)=>s.net.send("x",{...J,to:D},"x"),relay:(D,J,rt)=>s.net.audio(D,J.map(gt=>r.get(gt)?.br??[]),rt==="team"?s.me+"/t":s.me),step:D=>s.net.step(D.map(J=>r.get(J)?.br??[])),onData:j,onChange:()=>{Pe(),Ft(!0)}})),!ve&&Jt()&&l()&&s.voice.setScope("team"),window.__voice=s.voice,s.voice}function ct(){if(!s.entered||!s.net)return;let D=E(s.me),J=[...m(),...l()?[]:[s.me]].sort(),rt=Qt=>J.indexOf(Qt)>=Kp,gt=[];for(let[Qt,ne]of r){if(!ne.in||!c(Qt))continue;let Yt=E(Qt);!D&&!Yt||gt.push({id:Qt,sn:ne.sn,offerer:D&&(!Yt||s.me<Qt),talks:Yt,mine:D,mate:Jt()&&ce(Qt),relayOnly:rt(Qt)||rt(s.me)})}fe(),ve||s.voice.setScope(Jt()&&l()?"team":"all"),s.voice.setPeers(gt),!D&&!p()&&s.voice.micOn&&(s.voice.setMic(!1),(!l()||y(s.me))&&ft("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0643"))}let bt=(D,J)=>{let[rt,gt]=J.split("/");rt!==s.me&&E(rt)&&(!gt||ce(rt))&&s.voice?.onRelay(rt,D)},_t={NotAllowedError:"\u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627\u0646\u0639 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0633\u0645\u062D \u0644\u0647 \u0645\u0646 \u0625\u0639\u062F\u0627\u062F\u0627\u062A \u0627\u0644\u0645\u0648\u0642\u0639\u060C \u062B\u0645 \u0627\u0636\u063A\u0637 \u0627\u0644\u0632\u0631 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",NotFoundError:"\u0645\u0627 \u0644\u0642\u064A\u0646\u0627 \u0645\u0627\u064A\u0643 \u0641\u064A \u062C\u0647\u0627\u0632\u0643. \u0648\u0635\u0651\u0644 \u0633\u0645\u0627\u0639\u0629 \u0641\u064A\u0647\u0627 \u0645\u0627\u064A\u0643 \u0648\u062C\u0631\u0651\u0628.",NotReadableError:"\u0627\u0644\u0645\u0627\u064A\u0643 \u0645\u0634\u063A\u0648\u0644 \u0628\u0628\u0631\u0646\u0627\u0645\u062C \u062B\u0627\u0646\u064A. \u0627\u0642\u0641\u0644\u0647 \u0648\u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",Unsupported:"\u0647\u0630\u0627 \u0627\u0644\u0645\u062A\u0635\u0641\u062D \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u0645\u0627\u064A\u0643. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0623\u0648 \u0643\u0631\u0648\u0645."};async function Ot(D){if(e.unlock(),D&&!E(s.me)&&!p()){ft("\u0627\u0644\u0631\u0626\u064A\u0633 \u0642\u0627\u0641\u0644 \u0645\u0627\u064A\u0643\u0643");return}try{let J=D&&!s.voice?.had;await fe().setMic(D),J&&(s.voice.had=!0,e.renew?.())}catch(J){ft(_t[J.name]??"\u0645\u0627 \u0642\u062F\u0631\u0646\u0627 \u0646\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643. \u062C\u0631\u0651\u0628 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629.",6e3)}Pe(),Ft(!0)}let At=D=>{let J=r.get(D);return!!J?.mic&&E(D)&&(J.sc!=="team"||ce(D))};setInterval(()=>{if(!s.voice||document.hidden)return;let D=(J,rt)=>{if(rt=rt<.03?0:Math.round(rt*12)/12,J._l!==rt)return J._l=rt,J.style.setProperty("--lvl",rt.toFixed(2)),!0};D(jt("#mic"),s.voice.level(s.me));for(let J of document.querySelectorAll("[data-id]")){let rt=s.voice.level(J.dataset.id);D(J,rt)&&J.classList.toggle("talk",rt>.06)}},110);async function he(D){let J=(nn.get("room:"+s.room)?.ids??[]).filter(gt=>gt.kind===D||gt.kind==="p"),rt=sa.get("id:"+s.room);J.sort((gt,Qt)=>(Qt.id===rt)-(gt.id===rt));for(let gt of J)if(await Gt(gt.id,gt.id===rt?1500:450))return gt;return null}async function Gt(D,J){if(!navigator.locks)return!0;let rt=performance.now()+J;do{if(await new Promise(Qt=>navigator.locks.request(`${"bil"}:${s.room}:${D}`,{ifAvailable:!0},ne=>(Qt(!!ne),ne?new Promise(()=>{}):null))))return!0;await new Promise(Qt=>setTimeout(Qt,120))}while(performance.now()<rt);return!1}async function de(D,J){s.kind=D;let rt=null;if(J)s.room=di(12),s.entered=!0,s.me=di(),history.replaceState(null,"","#"+s.room),await Gt(s.me,0),s.S=J(s.me);else{rt=await he(D);let gt=nn.get("room:"+s.room);if(gt&&Date.now()-gt.t<(n.stay??Bc)&&n.valid(gt.S))s.S=gt.S,n.restore?.(gt.X);else if(rt)return nn.del("room:"+s.room),history.replaceState(null,"",location.pathname),location.reload();rt?(s.me=rt.id,s.kind=rt.kind,s.entered=rt.in):(s.me=di(),await Gt(s.me,0))}sa.set("id:"+s.room,s.me),Xt(),document.body.classList.add("in"),n.onEnter?.(J?"new":s.entered?"back":"door"),L(!1),s.entered?tt(J?"invite":null):tt(s.kind==="v"?"guest":"join"),s.net=await Hu(s.room,s.me,{cfg:t,onJson:Ct,onAudio:bt,onLink:gt=>{s.links=gt,gt&&s.bornAt===1/0&&(s.bornAt=performance.now()),Pe(),gt&&Ft()}}),s.net.onUp=()=>{Ft(!0),G()},setInterval(()=>{Ft();for(let[gt,Qt]of r)performance.now()-Qt.at>9e4&&r.delete(gt);for(let gt of o())s.S.seats[gt]&&_(s.S.seats[gt].id);C(),Wt()},6e3),ee()}let Xt=()=>{s.entered&&s.kind==="p"&&nn.set("last",{room:s.room,t:Date.now()})};function Kt(){let D=jt("#nm");D&&(s.myName=ra(D.value),Lr.set("store:nm",JSON.stringify(s.myName)))}function z(D){Kt(),s.entered=!0,Xt(),e.unlock(),fe().unlock(),tt(null),n.onEnter?.("in"),Ft(!0),L(!1),D&&setTimeout(()=>Ot(!0),0)}addEventListener("pagehide",()=>s.net?.send("p",{bye:1},"p")),document.addEventListener("visibilitychange",()=>{document.visibilityState==="visible"&&(s.net?.kick(),setTimeout(()=>Ft(!0),300),ee(),document.title=i)}),addEventListener("online",()=>s.net?.kick()),addEventListener("pageshow",D=>D.persisted&&s.net?.kick());let Ne=()=>{let D=location.hash.match(/^#(g-)?([2-9a-hjkmnp-z]{8,16})$/);return D&&{room:D[2],k:D[1]?"v":"p"}};addEventListener("hashchange",()=>{let D=Ne();D&&D.room!==s.room&&location.reload()});async function ee(){try{await navigator.wakeLock?.request("screen")}catch{}}function Re(){try{for(let D of Object.keys(localStorage))D.startsWith("bil:room:")&&Date.now()-(oa(Lr.get(D))?.t??0)>Bc&&localStorage.removeItem(D)}catch{}}async function Lt(){try{let D=((await(await fetch(location.pathname,{cache:"no-store"})).text()).match(/app\.js\?v=(\w+)/)??[])[1];if(!D||D===tm||sa.get("upd")===D||!ot.includes(s.sheet))return;sa.set("upd",D),location.reload()}catch{}}let Ce=null,te=()=>matchMedia("(display-mode: standalone)").matches||navigator.standalone===!0,qt=()=>{let D=navigator.userAgent,J=/iPhone|iPad|iPod/.test(D)||/Macintosh/.test(D)&&navigator.maxTouchPoints>1,rt=/Safari/.test(D)&&!/Chrome|Chromium|CriOS|Edg|OPR|Android/.test(D);return J?"\u0627\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0641\u064A \u0633\u0641\u0627\u0631\u064A\u060C \u0627\u0636\u063A\u0637 \u0632\u0631 \u0627\u0644\u0645\u0634\u0627\u0631\u0643\u0629\u060C \u062B\u0645 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 \u0627\u0644\u0634\u0627\u0634\u0629 \u0627\u0644\u0631\u0626\u064A\u0633\u064A\u0629\xBB.":rt?"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \xAB\u0645\u0644\u0641\xBB \u0641\u064A \u0633\u0641\u0627\u0631\u064A \u0627\u062E\u062A\u0631 \xAB\u0625\u0636\u0627\u0641\u0629 \u0625\u0644\u0649 Dock\xBB.":/Firefox/.test(D)?"\u0641\u0627\u064A\u0631\u0641\u0648\u0643\u0633 \u0645\u0627 \u064A\u062F\u0639\u0645 \u0627\u0644\u062A\u062D\u0645\u064A\u0644. \u0627\u0641\u062A\u062D \u0627\u0644\u0631\u0627\u0628\u0637 \u0641\u064A \u0643\u0631\u0648\u0645 \u0648\u0627\u0636\u063A\u0637 \u0646\u0641\u0633 \u0627\u0644\u0632\u0631.":"\u0645\u0646 \u0642\u0627\u0626\u0645\u0629 \u0643\u0631\u0648\u0645 (\u0627\u0644\u0646\u0642\u0627\u0637 \u0627\u0644\u062B\u0644\u0627\u062B \u0641\u0648\u0642) \u0627\u062E\u062A\u0631 \u062A\u062B\u0628\u064A\u062A \u0627\u0644\u0635\u0641\u062D\u0629 \u0643\u062A\u0637\u0628\u064A\u0642. \u0625\u0630\u0627 \u0645\u0627 \u0644\u0642\u064A\u062A\u0647\u0627\u060C \u0641\u0627\u0644\u0644\u0639\u0628\u0629 \u0645\u062D\u0645\u0651\u0644\u0629 \u0639\u0646\u062F\u0643 \u0645\u0646 \u0642\u0628\u0644."};addEventListener("beforeinstallprompt",D=>{D.preventDefault(),Ce=D}),addEventListener("appinstalled",()=>{Ce=null,ft("\u062A\u062D\u0645\u0651\u0644\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643"),s.sheet==="home"&&tt("home")});let I=[];function S(D){let J=Array.isArray(D)?D:D?.games;if(!Array.isArray(J))return;let rt=v().replace(/\/$/,"");I=J.map(gt=>({name:String(gt?.name??gt?.title??"").slice(0,40),url:String(gt?.url??gt?.link??"")})).filter(gt=>gt.name&&/^https?:\/\//.test(gt.url)&&gt.url.replace(/\/$/,"")!==rt).slice(0,30),I.length&&s.sheet==="home"&&tt("home",!0)}let $=()=>fetch(t.store??jp,{cache:"no-cache"}).then(D=>D.ok?D.json():null).then(S).catch(()=>{}),pt=()=>`<label class="field"><span>\u0627\u0633\u0645\u0643 (\u0627\u062E\u062A\u064A\u0627\u0631\u064A)</span><input id="nm" maxlength="14" autocomplete="nickname" enterkeyhint="done" value="${mi(s.myName)}"></label>`,lt=D=>`<div class="teams">${n.groups().map(J=>`<div>${J.h?`<h3>${J.h}</h3>`:""}${J.seats.map(rt=>{let gt=s.S.seats[rt],Qt=!gt||D&&!h(rt),ne=n.seatTag?.(rt)??"";return D&&Qt?`<button class="seat" data-seat="${rt}" aria-pressed="${s.want===rt}">${ne}${s.want===rt?"\u0645\u0643\u0627\u0646\u0643":"\u0627\u062C\u0644\u0633 \u0647\u0646\u0627"}</button>`:`<div class="seat taken">${ne}<span>${gt?mi(gt.nm||(gt.id===s.me?"\u0623\u0646\u062A":"\u0644\u0627\u0639\u0628")):n.words.empty??"\u0641\u0627\u0636\u064A"}</span></div>`}).join("")}</div>`).join("")}</div>`,Tt=(D,J)=>`<div class="row">${Ee("share"+D,"\u0623\u0631\u0633\u0644",J)}${Ee("copy"+D,"\u0627\u0646\u0633\u062E")}${Ee("qr"+D,"QR","slimb")}</div>`,Pt={home(){let D=nn.get("last"),J=D&&Date.now()-D.t<(n.stay??Bc)&&nn.get("room:"+D.room)?.S,rt=!1;try{rt=n.valid(J)&&n.resumable(J)}catch{}return`<h1>${n.title[0]}${n.title[1]?` <span lang="en" dir="ltr">${n.title[1]}</span>`:""}</h1><p>${n.words.home}</p><div class="row">${Ee("setup","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629","main")}${rt?Ee("resume","\u0627\u0631\u062C\u0639 \u0644\u062C\u0644\u0633\u062A\u0643"):Ee("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}</div><div class="row slim">${te()?"":Ee("install","\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643")}${I.length?Ee("store","\u0623\u0644\u0639\u0627\u0628\u0646\u0627","slimb"):""}</div>`},store:()=>`<h2>\u0623\u0644\u0639\u0627\u0628\u0646\u0627</h2><div class="list">${I.map(D=>`<a class="lnk" href="${mi(D.url)}">${mi(D.name)}</a>`).join("")}${Ee("close","\u0631\u062C\u0648\u0639")}</div>`,setup:()=>`<h2>\u062C\u0647\u0651\u0632 \u0627\u0644\u062C\u0644\u0633\u0629</h2>${n.setup(s.opt)}${pt()}<div class="row">${Ee("new","\u0627\u0641\u062A\u062D \u0627\u0644\u062C\u0644\u0633\u0629","main")}${Ee("home","\u0631\u062C\u0648\u0639")}</div>`,install:()=>`<h2>\u062D\u0645\u0651\u0644 \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0644\u0649 \u062C\u0647\u0627\u0632\u0643</h2><p>${qt()}</p><div class="row">${Ee("close","\u0631\u062C\u0648\u0639","main")}</div>`,invite(){let D=!b()&&!s.S.over,J=u()&&!s.S.on&&n.canStart();return`<h2>${D?"\u0623\u0631\u0633\u0644 \u0627\u0644\u0631\u0627\u0628\u0637 \u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641 \u064A\u062D\u0636\u0631\u0648\u0646"}</h2><p class="sub">${n.ruleText(s.S)}</p>${n.showSeats?.()===!1?"":lt(!1)}
      ${D?`<div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646</b><span>${n.words.pLink()}</span>${Tt("P","main")}</div>`:""}
      <div class="inv"><b>\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641</b><span>${n.words.gLink}</span>${Tt("G",D?"":"main")}</div>
      ${J?`<div class="row slim">${Ee("startNow",n.words.start(),"main")}</div>`:""}${s.S.on||s.backTo?`<div class="row slim">${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`:""}`},qr:()=>`<h2>${at==="P"?"\u0631\u0627\u0628\u0637 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646":"\u0631\u0627\u0628\u0637 \u0627\u0644\u0636\u064A\u0648\u0641"}</h2><p class="sub">\u064A\u0648\u062C\u0651\u0647 \u0643\u0627\u0645\u064A\u0631\u0627 \u062C\u0648\u0627\u0644\u0647 \u0639\u0644\u0649 \u0627\u0644\u0631\u0645\u0632 \u0648\u062A\u0641\u062A\u062D \u0627\u0644\u0644\u0639\u0628\u0629 \u0639\u0646\u062F\u0647.</p><div class="qr">${P(at==="P"?R():w())}</div><div class="row">${Ee("close","\u0631\u062C\u0648\u0639","main")}</div>`,tips:()=>`<h2>\u0643\u064A\u0641 \u0623\u0644\u0639\u0628</h2><ol class="tips">${n.tips().map(([D,J])=>`<li><b>${D}</b> ${J}</li>`).join("")}</ol><div class="row">${Ee("tipsOk",s.room?"\u0641\u0647\u0645\u062A\u060C \u0646\u0644\u0639\u0628":"\u0631\u062C\u0648\u0639","main")}</div>`,join(){let D=o().some(h);return b()&&o().every(h)?`<h2>\u0627\u0644\u0645\u0642\u0627\u0639\u062F \u0645\u0643\u062A\u0645\u0644\u0629</h2><p>\u062A\u0642\u062F\u0631 \u062A\u062D\u0636\u0631 \u0643\u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646.</p>${pt()}<div class="row">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}${Ee("mine","\u0627\u0628\u062F\u0623 \u062C\u0644\u0633\u0629 \u062C\u062F\u064A\u062F\u0629")}</div>`:((!s.want||!o().includes(s.want)||h(s.want))&&(s.want=o().find(rt=>!h(rt))??null),`<h2>\u0635\u0627\u062D\u0628\u0643 \u064A\u062F\u0639\u0648\u0643 \u0644\u0644\u0639\u0628</h2>${D?`<p class="sub">${n.ruleText(s.S)}</p>`:""}${n.showSeats?.()===!1?`<p>${D?n.words.waits:"\u0627\u062F\u062E\u0644\u060C \u0648\u062A\u0628\u062F\u0623 \u0627\u0644\u0644\u0639\u0628\u0629 \u0623\u0648\u0644 \u0645\u0627 \u064A\u0643\u0648\u0646 \u0635\u0627\u062D\u0628\u0643 \u0641\u0627\u062A\u062D \u0627\u0644\u0635\u0641\u062D\u0629."}</p>`:lt(!0)}${pt()}<div class="row">${Ee("inMic","\u0627\u062F\u062E\u0644 \u0648\u0643\u0644\u0651\u0645\u0647\u0645","main")}${Ee("inQuiet","\u0627\u062F\u062E\u0644 \u0628\u062F\u0648\u0646 \u0645\u0627\u064A\u0643")}</div><div class="row slim">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641")}</div>`)},guest:()=>`<h2>\u0623\u0646\u062A \u0645\u062F\u0639\u0648 \u062A\u062D\u0636\u0631 \u0627\u0644\u0644\u0639\u0628\u0629</h2><p>\u062A\u0634\u0648\u0641 \u0627\u0644\u0644\u0639\u0628 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646. ${s.S.pm.open?"\u0648\u0645\u0627\u064A\u0643\u0643 \u064A\u0634\u062A\u063A\u0644 \u0625\u0630\u0627 \u0636\u063A\u0637\u062A\u0647.":"\u0648\u0645\u0627\u064A\u0643\u0643 \u0645\u0642\u0641\u0648\u0644 \u0644\u064A\u0646 \u064A\u0641\u062A\u062D\u0647 \u0627\u0644\u0631\u0626\u064A\u0633."}</p>${pt()}<div class="row">${Ee("asGuest","\u0627\u062F\u062E\u0644 \u0643\u0636\u064A\u0641","main")}</div>`,people(){let D=m(),J=u(),rt=!l()&&s.entered,gt=s.S.pm.mute.filter(ne=>a(ne)),Qt=(ne,Yt)=>`<div class="man" data-id="${mi(ne)}"><i class="ear"></i><span>${mi(Yt)}${y(ne)?"\u060C \u0645\u0643\u062A\u0648\u0645":r.get(ne)?.mic&&E(ne)?"\u060C \u0645\u0627\u064A\u0643\u0647 \u0634\u063A\u0651\u0627\u0644":""}</span>${J&&ne!==s.me?`<button data-mute="${mi(ne)}">${y(ne)?"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0647":"\u0627\u0643\u062A\u0645\u0647"}</button>`:""}</div>`;return`<h2>\u0627\u0644\u062D\u0636\u0648\u0631</h2>${J?`<p class="sub">${s.S.pm.open?"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0641\u062A\u0648\u062D\u0629: \u0643\u0644 \u0636\u064A\u0641 \u064A\u0634\u063A\u0651\u0644 \u0645\u0627\u064A\u0643\u0647 \u0628\u0646\u0641\u0633\u0647.":"\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641 \u0645\u0642\u0641\u0648\u0644\u0629: \u064A\u0633\u0645\u0639\u0648\u0646 \u0628\u0633."}</p><div class="row">${Ee("gOpen",s.S.pm.open?"\u0627\u0642\u0641\u0644 \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0641\u062A\u062D \u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641","main")}${D.length&&s.S.pm.open?Ee("gMute",D.every(y)?"\u0627\u0641\u062A\u062D \u0644\u0644\u0643\u0644":"\u0627\u0643\u062A\u0645 \u0627\u0644\u0643\u0644"):""}</div>`:""}<div class="men">${rt?Qt(s.me,s.myName||"\u0623\u0646\u062A"):""}${[...D,...gt].map(ne=>Qt(ne,x(ne))).join("")}${!D.length&&!rt&&!gt.length?"<p>\u0645\u0627 \u062F\u062E\u0644 \u0636\u064A\u0648\u0641 \u0644\u0644\u062D\u064A\u0646.</p>":""}</div><div class="row slim">${Ee("invite","\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641")}${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},...n.sheets},ot=["home","setup","join","guest","store","door"],at="P",Et=()=>ot.includes(s.sheet)||!s.room;function P(D){let J=Yu(0,"M");J.addData(D),J.make();let rt=J.getModuleCount(),gt="";for(let Qt=0;Qt<rt;Qt++)for(let ne=0;ne<rt;ne++)J.isDark(Qt,ne)&&(gt+=`M${ne} ${Qt}h1v1h-1z`);return`<svg viewBox="-3 -3 ${rt+6} ${rt+6}" role="img" aria-label="\u0631\u0645\u0632 QR \u0644\u0644\u0631\u0627\u0628\u0637" shape-rendering="crispEdges"><rect x="-3" y="-3" width="${rt+6}" height="${rt+6}" fill="#fff"/><path d="${gt}" fill="#12302b"/></svg>`}function tt(D,J){let rt=jt("#sheet"),gt=jt("#sheetIn"),Qt=D?Pt[D]():"";if(J&&s.sheet===D){let ne=jt("#nm"),Yt=ne?.value,Oe=document.activeElement===ne&&ne,$e=Oe&&ne.selectionStart;if(gt._h===Qt)return;if(gt._h=Qt,gt.innerHTML=Qt,ne&&jt("#nm")&&(jt("#nm").value=Yt,Oe)){jt("#nm").focus();try{jt("#nm").setSelectionRange($e,$e)}catch{}}return n.onSheet?.(D,!0),nt()}s.sheet=D,document.body.classList.toggle("home",!!D&&Et()),rt.classList.toggle("open",!!D),rt.dataset.k=D??"",D&&(gt._h=Qt,gt.innerHTML=Qt,gt.scrollTop=0),jt("#hud").inert=!!D&&Et(),n.onSheet?.(D,!1),nt()}function nt(){let D=document.documentElement.style;D.setProperty("--dock",(innerWidth>innerHeight?0:jt("#dock").offsetHeight)+"px"),D.setProperty("--foe",jt("#foe").offsetHeight+"px"),n.inset({W:innerWidth,H:innerHeight,wide:innerWidth>innerHeight,home:document.body.classList.contains("home"),sheet:s.sheet?jt("#sheet").offsetHeight:0,sheetW:s.sheet?jt("#sheet").offsetWidth:0,foe:jt("#foe").offsetHeight,dock:jt("#dock").offsetHeight,col:jt("#hud").offsetWidth})}addEventListener("resize",()=>setTimeout(nt,30));let Mt=new ResizeObserver(()=>nt());Mt.observe(jt("#dock")),Mt.observe(jt("#foe"));let St;function ft(D,J=3200){let rt=jt("#toast");rt.textContent=D,rt.classList.add("show"),clearTimeout(St),St=setTimeout(()=>rt.classList.remove("show"),J)}async function $t(D){try{await navigator.clipboard.writeText(D)}catch{let J=Object.assign(document.createElement("textarea"),{value:D});document.body.append(J),J.select(),document.execCommand("copy"),J.remove()}ft("\u0627\u0646\u062A\u0633\u062E \u0627\u0644\u0631\u0627\u0628\u0637")}async function se(D){if(navigator.share)try{await navigator.share({url:D})}catch(J){J.name!=="AbortError"&&$t(D)}else open("https://wa.me/?text="+encodeURIComponent(D),"_blank","noopener")}let xt=null,zt=()=>{xt=s.backTo,s.backTo="invite",tt("qr")},ue={setup(){tt("setup")},home(){Kt(),tt("home")},new(){Kt(),nn.set("opt",s.opt),de("p",D=>n.create(D,s.opt,s.myName))},resume(){location.hash=nn.get("last").room,location.reload()},mine(){history.replaceState(null,"",location.pathname),location.reload()},invite(){s.backTo=s.sheet==="people"?"people":"menu",tt("invite")},close(){let D=s.backTo==="menu"&&s.sheet==="invite"?null:s.backTo;s.backTo=s.sheet==="qr"?xt:null,tt(D)},store(){s.backTo="home",tt("store")},async install(){if(!Ce)return Kt(),s.backTo=s.sheet,tt("install");let D=Ce;Ce=null,D.prompt(),(await D.userChoice).outcome!=="accepted"&&(Ce=D),s.sheet==="home"&&tt("home")},shareP:()=>se(R()),copyP:()=>$t(R()),shareG:()=>se(w()),copyG:()=>$t(w()),qrP(){at="P",zt()},qrG(){at="G",zt()},tips(){s.backTo=null,tt("tips")},tipsOk(){nn.set("seen",1),tt(s.room?null:"home"),Pe()},people(){s.backTo=null,tt("people")},gOpen(){A({open:!s.S.pm.open,ok:[]}),C(),tt("people",!0)},gMute(){let D=m(),J=D.every(y);A({mute:J?s.S.pm.mute.filter(rt=>!D.includes(rt)):[...new Set([...s.S.pm.mute,...D])].slice(-60)}),C(),tt("people",!0)},startNow(){n.start?n.start():It({},!0)},inMic:()=>z(!0),inQuiet:()=>z(!1),asGuest(){s.kind="v",z(!1)},...n.act};jt("#sheet").addEventListener("click",D=>{let J=D.target.closest("button");if(!(!J||J.disabled)){if(e.unlock(),s.voice?.unlock(),J.dataset.set){let rt=J.dataset.v;return s.opt={...s.opt,[J.dataset.set]:typeof n.defaults[J.dataset.set]=="number"?+rt:rt},tt("setup",!0)}if(J.dataset.seat)return s.want=J.dataset.seat,tt("join",!0);if(J.dataset.mute)return F(J.dataset.mute,!y(J.dataset.mute)),C(),tt("people",!0);n.onClick?.(J)||ue[J.id]?.()}}),jt("#sheet").addEventListener("keydown",D=>{D.key==="Enter"&&D.target.id==="nm"&&(D.preventDefault(),D.target.blur())}),jt("#mic").onclick=()=>Ot(!s.voice?.micOn),jt("#crowd").onclick=()=>{s.backTo=null,tt("people")},jt("#hear").onclick=()=>{s.voice?.unlock(),Pe()};let Dt=()=>{s.backTo=null,tt(s.sheet==="menu"?null:!s.S.on&&l()?"invite":"menu")};jt("#menu").onclick=()=>n.onMenu?.()||Dt();let Se=jt("#scope");Se&&(Se.onclick=()=>{ve=!0,fe().setScope(s.voice.scope==="team"?"all":"team"),ft(s.voice.scope==="team"?"\u0635\u0648\u062A\u0643 \u0627\u0644\u062D\u064A\u0646 \u064A\u0648\u0635\u0644 \u0644\u0634\u0631\u064A\u0643\u0643 \u0641\u0642\u0637":"\u0627\u0644\u062D\u064A\u0646 \u064A\u0633\u0645\u0639\u0643 \u0627\u0644\u0643\u0644\u060C \u0648\u0645\u0639\u0647\u0645 \u0627\u0644\u0636\u064A\u0648\u0641"),Pe(),Ft(!0)}),jt("#sit").onclick=()=>{let D=jt("#sit").dataset.k;D&&vt(D)};function Pe(){if(!s.room)return;let D=l(),J=s.entered&&!D,rt=s.voice,gt=!!rt?.micOn,Qt=jt("#mic"),ne=s.entered&&E(s.me);Qt.classList.toggle("on",gt),e.quiet?.(gt),Qt.setAttribute("aria-pressed",gt),Qt.hidden=!!J&&!ne,ti("#micLabel",gt?"\u0627\u0644\u0645\u0627\u064A\u0643 \u0634\u063A\u0651\u0627\u0644":D&&y(s.me)?"\u0645\u0627\u064A\u0643\u0643 \u0645\u0643\u062A\u0648\u0645":"\u0634\u063A\u0651\u0644 \u0627\u0644\u0645\u0627\u064A\u0643");let Yt=m().length+(J?1:0);if(jt("#crowd").hidden=!Yt,fs("#crowd",`<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="8" r="4"/><path d="M4.5 20c.8-4 3.700-6 7.500-6s6.700 2 7.500 6"/></svg><span>${hn(Yt)}</span>`),jt("#crowd").setAttribute("aria-label",`\u0627\u0644\u062D\u0636\u0648\u0631 ${hn(Yt)}`),Se){let Un=rt?rt.scope==="team":Jt();Se.hidden=!(Jt()&&D),Se.classList.toggle("all",!Un),ti("#scope",Un?"\u064A\u0633\u0645\u0639\u0643: \u0634\u0631\u064A\u0643\u0643":"\u064A\u0633\u0645\u0639\u0643: \u0627\u0644\u0643\u0644")}let Oe=rt?[...rt.links].filter(([Un])=>gt||r.get(Un)?.mic).map(([,Un])=>Un.mode):[];ti("#voice",rt?.blocked?"":Oe.includes("relay")?"\u0627\u0644\u0635\u0648\u062A \u0639\u0628\u0631 \u062E\u0627\u062F\u0645 \u0648\u0633\u064A\u0637 (\u062A\u0623\u062E\u064A\u0631 \u0628\u0633\u064A\u0637)":""),jt("#hear").hidden=!rt?.blocked;let $e=J&&s.S.on&&!n.isOver?.()?o().find(M):null,hs=jt("#vacant");hs.hidden=!$e||s.kind==="p",$e&&(ti("#vacantText",s.S.seats[$e]?`${g($e)} \u063A\u0627\u064A\u0628`:n.words.vacant??"\u0641\u064A\u0647 \u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A"),jt("#sit").dataset.k=$e),n.hud(),document.hidden&&document.body.classList.contains("mine")&&(document.title="\u062F\u0648\u0631\u0643: "+i)}let bn=(D,J="")=>{let rt=s.S.seats[D];if(!rt)return'<span class="chip empty">\u0645\u0642\u0639\u062F \u0641\u0627\u0636\u064A</span>';let gt=rt.id===s.me?s.voice?.micOn:At(rt.id);return`<span class="chip ${h(D)?"":"away"} ${gt?"mic":""} ${J}" data-id="${mi(rt.id)}"><i class="ear"></i><span>${mi(g(D))}</span></span>`};function cs(){Re();let D=Ne();D?(s.room=D.room,de(D.k)):tt("home"),document.body.classList.add("ready"),Lt(),$(),document.fonts?.ready.then(nt)}return Object.assign(s,{seatsNow:o,seatOf:a,mySeat:l,alive:c,present:h,boss:d,amBoss:u,goneFor:_,freeSeat:M,full:b,guests:m,nameOf:g,personName:x,speaks:E,muted:y,mute:F,setPerm:A,changed:L,commit:dt,setSeats:It,takeSeat:vt,publish:G,hi:Ft,onJson:Ct,refresh:Wt,mic:Ot,audible:At,sameTeam:ce,show:tt,insets:nt,toast:ft,hud:Pe,chip:bn,seatList:lt,ACT:ue,start:cs,store:nn,send:(D,J,rt)=>s.net?.send(D,J,rt??D),cast:W,tell:(D,J)=>s.net?.send("x",{...J,k:"app",to:D},"x"),pLink:R,gLink:w,TITLE:i,isEntry:Et})}var Cf=0,bh=1,Pf=2;var wo=1,If=2,dr=3,es=0,ln=1,vn=2,Ts=0,pr=1,wh=2,Th=3,Eh=4,Lf=5;var Es=100,Df=101,Nf=102,Uf=103,Ff=104,Of=200,Bf=201,kf=202,zf=203,Ah=204,Rh=205,Hf=206,Gf=207,Vf=208,Wf=209,Xf=210,qf=211,Yf=212,$f=213,Zf=214,La=0,Da=1,Na=2,sr=3,Ua=4,Fa=5,Oa=6,Ba=7,dl=0,Jf=1,Kf=2,ai=0,Ch=1,Ph=2,Ih=3,Lh=4,Dh=5,Nh=6,To=7;var Uh=300,As=301,mr=302,pl=303,ml=304,rr=1e3,ni=1001,ka=1002,qe=1003,Qf=1004;var Eo=1005;var _n=1006,gl=1007;var Ci=1008;var Mn=1009,Fh=1010,Oh=1011,gr=1012,_l=1013,$n=1014,Hn=1015,Zn=1016,xl=1017,yl=1018,Rs=1020,Bh=35902,kh=35899,zh=1021,Hh=1022,Jn=1023,bi=1026,Pi=1027,vl=1028,Ml=1029,ns=1030,Sl=1031;var bl=1033,Ao=33776,Ro=33777,Co=33778,Po=33779,wl=35840,Tl=35841,El=35842,Al=35843,Rl=36196,Cl=37492,Pl=37496,Il=37488,Ll=37489,Io=37490,Dl=37491,Nl=37808,Ul=37809,Fl=37810,Ol=37811,Bl=37812,kl=37813,zl=37814,Hl=37815,Gl=37816,Vl=37817,Wl=37818,Xl=37819,ql=37820,Yl=37821,$l=36492,Zl=36494,Jl=36495,Kl=36283,Ql=36284,Lo=36285,jl=36286;var Vr=2300,za=2301,Pa=2302,hh=2303,uh=2400,fh=2401,dh=2402;var jf=3200;var Do=0,td=1,Ii="",gn="srgb",Wr="srgb-linear",Xr="linear",De="srgb";var Ia=7680;var ed=519,nd=512,id=513,sd=514,Gh=515,rd=516,od=517,Vh=518,Wh=519,ad=35044;var Xh="300 es",Bn=2e3,or=2001;function em(n){for(let t=n.length-1;t>=0;--t)if(n[t]>=65535)return!0;return!1}function nm(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}function qr(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function ld(){let n=qr("canvas");return n.style.display="block",n}var Zu={},ar=null;function qh(...n){let t="THREE."+n.shift();ar?ar("log",t,...n):console.log(t,...n)}function cd(n){let t=n[0];if(typeof t=="string"&&t.startsWith("TSL:")){let e=n[1];e&&e.isStackTrace?n[0]+=" "+e.getLocation():n[1]='Stack trace not available. Enable "THREE.Node.captureStackTrace" to capture stack traces.'}return n}function oe(...n){n=cd(n);let t="THREE."+n.shift();if(ar)ar("warn",t,...n);else{let e=n[0];e&&e.isStackTrace?console.warn(e.getError(t)):console.warn(t,...n)}}function le(...n){n=cd(n);let t="THREE."+n.shift();if(ar)ar("error",t,...n);else{let e=n[0];e&&e.isStackTrace?console.error(e.getError(t)):console.error(t,...n)}}function _s(...n){let t=n.join(" ");t in Zu||(Zu[t]=!0,oe(...n))}function hd(n,t,e){return new Promise(function(i,s){function r(){switch(n.clientWaitSync(t,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:s();break;case n.TIMEOUT_EXPIRED:setTimeout(r,e);break;default:i()}}setTimeout(r,e)})}var ud={[La]:La,[Na]:Oa,[Ua]:Ua,[sr]:Fa,[Da]:Da,[Oa]:Na,[Ba]:Ba,[Fa]:sr},si=class{addEventListener(t,e){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[t]===void 0&&(i[t]=[]),i[t].indexOf(e)===-1&&i[t].push(e)}hasEventListener(t,e){let i=this._listeners;return i===void 0?!1:i[t]!==void 0&&i[t].indexOf(e)!==-1}removeEventListener(t,e){let i=this._listeners;if(i===void 0)return;let s=i[t];if(s!==void 0){let r=s.indexOf(e);r!==-1&&s.splice(r,1)}}dispatchEvent(t){let e=this._listeners;if(e===void 0)return;let i=e[t.type];if(i!==void 0){t.target=this;let s=i.slice(0);for(let r=0,o=s.length;r<o;r++)s[r].call(this,t);t.target=null}}},un=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var kc=Math.PI/180,Ha=180/Math.PI;function _r(){let n=Math.random()*4294967295|0,t=Math.random()*4294967295|0,e=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(un[n&255]+un[n>>8&255]+un[n>>16&255]+un[n>>24&255]+"-"+un[t&255]+un[t>>8&255]+"-"+un[t>>16&15|64]+un[t>>24&255]+"-"+un[e&63|128]+un[e>>8&255]+"-"+un[e>>16&255]+un[e>>24&255]+un[i&255]+un[i>>8&255]+un[i>>16&255]+un[i>>24&255]).toLowerCase()}function Me(n,t,e){return Math.max(t,Math.min(e,n))}function im(n,t){return(n%t+t)%t}function zc(n,t,e){return(1-e)*n+e*t}function fd(n){return Math.pow(2,Math.floor(Math.log(n)/Math.LN2))}function Yh(n){switch(n.constructor){case Uint32Array:return 4294967295;case Uint16Array:return 65535;case Uint8Array:case Uint8ClampedArray:return 255;case Int32Array:return 2147483647;case Int16Array:return 32767;case Int8Array:return 127;default:return}}function sm(n,t){if(t.constructor===Float32Array)return n;let e=Yh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.max(n/e,-1)}function rm(n,t){if(t.constructor===Float32Array)return n;let e=Yh(t);if(e===void 0)throw new Error("THREE.MathUtils: Invalid component type.");return Math.round(n*e)}var jh=class jh{constructor(t=0,e=0){this.x=t,this.y=e}get width(){return this.x}set width(t){this.x=t}get height(){return this.y}set height(t){this.y=t}set(t,e){return this.x=t,this.y=e,this}setScalar(t){return this.x=t,this.y=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;default:throw new Error("THREE.Vector2: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;default:throw new Error("THREE.Vector2: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y)}copy(t){return this.x=t.x,this.y=t.y,this}add(t){return this.x+=t.x,this.y+=t.y,this}addScalar(t){return this.x+=t,this.y+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this}subScalar(t){return this.x-=t,this.y-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this}multiply(t){return this.x*=t.x,this.y*=t.y,this}multiplyScalar(t){return this.x*=t,this.y*=t,this}divide(t){return this.x/=t.x,this.y/=t.y,this}divideScalar(t){return this.multiplyScalar(1/t)}applyMatrix3(t){let e=this.x,i=this.y,s=t.elements;return this.x=s[0]*e+s[3]*i+s[6],this.y=s[1]*e+s[4]*i+s[7],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this}clamp(t,e){return this.x=Me(this.x,t.x,e.x),this.y=Me(this.y,t.y,e.y),this}clampScalar(t,e){return this.x=Me(this.x,t,e),this.y=Me(this.y,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Me(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(t){return this.x*t.x+this.y*t.y}cross(t){return this.x*t.y-this.y*t.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(Me(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y;return e*e+i*i}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this}equals(t){return t.x===this.x&&t.y===this.y}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this}rotateAround(t,e){let i=Math.cos(e),s=Math.sin(e),r=this.x-t.x,o=this.y-t.y;return this.x=r*i-o*s+t.x,this.y=r*s+o*i+t.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}};jh.prototype.isVector2=!0;var wt=jh,yn=class{constructor(t=0,e=0,i=0,s=1){this.isQuaternion=!0,this._x=t,this._y=e,this._z=i,this._w=s}static slerpFlat(t,e,i,s,r,o,a){let l=i[s+0],c=i[s+1],h=i[s+2],d=i[s+3],u=r[o+0],f=r[o+1],_=r[o+2],b=r[o+3];if(d!==b||l!==u||c!==f||h!==_){let m=l*u+c*f+h*_+d*b;m<0&&(u=-u,f=-f,_=-_,b=-b,m=-m);let g=1-a;if(m<.9995){let x=Math.acos(m),M=Math.sin(x);g=Math.sin(g*x)/M,a=Math.sin(a*x)/M,l=l*g+u*a,c=c*g+f*a,h=h*g+_*a,d=d*g+b*a}else{l=l*g+u*a,c=c*g+f*a,h=h*g+_*a,d=d*g+b*a;let x=1/Math.sqrt(l*l+c*c+h*h+d*d);l*=x,c*=x,h*=x,d*=x}}t[e]=l,t[e+1]=c,t[e+2]=h,t[e+3]=d}static multiplyQuaternionsFlat(t,e,i,s,r,o){let a=i[s],l=i[s+1],c=i[s+2],h=i[s+3],d=r[o],u=r[o+1],f=r[o+2],_=r[o+3];return t[e]=a*_+h*d+l*f-c*u,t[e+1]=l*_+h*u+c*d-a*f,t[e+2]=c*_+h*f+a*u-l*d,t[e+3]=h*_-a*d-l*u-c*f,t}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get w(){return this._w}set w(t){this._w=t,this._onChangeCallback()}set(t,e,i,s){return this._x=t,this._y=e,this._z=i,this._w=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(t){return this._x=t.x,this._y=t.y,this._z=t.z,this._w=t.w,this._onChangeCallback(),this}setFromEuler(t,e=!0){let i=t._x,s=t._y,r=t._z,o=t._order,a=Math.cos,l=Math.sin,c=a(i/2),h=a(s/2),d=a(r/2),u=l(i/2),f=l(s/2),_=l(r/2);switch(o){case"XYZ":this._x=u*h*d+c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d-u*f*_;break;case"YXZ":this._x=u*h*d+c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d+u*f*_;break;case"ZXY":this._x=u*h*d-c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d-u*f*_;break;case"ZYX":this._x=u*h*d-c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d+u*f*_;break;case"YZX":this._x=u*h*d+c*f*_,this._y=c*f*d+u*h*_,this._z=c*h*_-u*f*d,this._w=c*h*d-u*f*_;break;case"XZY":this._x=u*h*d-c*f*_,this._y=c*f*d-u*h*_,this._z=c*h*_+u*f*d,this._w=c*h*d+u*f*_;break;default:oe("Quaternion: .setFromEuler() encountered an unknown order: "+o)}return e===!0&&this._onChangeCallback(),this}setFromAxisAngle(t,e){let i=e/2,s=Math.sin(i);return this._x=t.x*s,this._y=t.y*s,this._z=t.z*s,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(t){let e=t.elements,i=e[0],s=e[4],r=e[8],o=e[1],a=e[5],l=e[9],c=e[2],h=e[6],d=e[10],u=i+a+d;if(u>0){let f=.5/Math.sqrt(u+1);this._w=.25/f,this._x=(h-l)*f,this._y=(r-c)*f,this._z=(o-s)*f}else if(i>a&&i>d){let f=2*Math.sqrt(1+i-a-d);this._w=(h-l)/f,this._x=.25*f,this._y=(s+o)/f,this._z=(r+c)/f}else if(a>d){let f=2*Math.sqrt(1+a-i-d);this._w=(r-c)/f,this._x=(s+o)/f,this._y=.25*f,this._z=(l+h)/f}else{let f=2*Math.sqrt(1+d-i-a);this._w=(o-s)/f,this._x=(r+c)/f,this._y=(l+h)/f,this._z=.25*f}return this._onChangeCallback(),this}setFromUnitVectors(t,e){let i=t.dot(e)+1;return i<1e-8?(i=0,Math.abs(t.x)>Math.abs(t.z)?(this._x=-t.y,this._y=t.x,this._z=0,this._w=i):(this._x=0,this._y=-t.z,this._z=t.y,this._w=i)):(this._x=t.y*e.z-t.z*e.y,this._y=t.z*e.x-t.x*e.z,this._z=t.x*e.y-t.y*e.x,this._w=i),this.normalize()}angleTo(t){return 2*Math.acos(Math.abs(Me(this.dot(t),-1,1)))}rotateTowards(t,e){let i=this.angleTo(t);if(i===0)return this;let s=Math.min(1,e/i);return this.slerp(t,s),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(t){return this._x*t._x+this._y*t._y+this._z*t._z+this._w*t._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let t=this.length();return t===0?(this._x=0,this._y=0,this._z=0,this._w=1):(t=1/t,this._x=this._x*t,this._y=this._y*t,this._z=this._z*t,this._w=this._w*t),this._onChangeCallback(),this}multiply(t){return this.multiplyQuaternions(this,t)}premultiply(t){return this.multiplyQuaternions(t,this)}multiplyQuaternions(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=e._x,l=e._y,c=e._z,h=e._w;return this._x=i*h+o*a+s*c-r*l,this._y=s*h+o*l+r*a-i*c,this._z=r*h+o*c+i*l-s*a,this._w=o*h-i*a-s*l-r*c,this._onChangeCallback(),this}slerp(t,e){let i=t._x,s=t._y,r=t._z,o=t._w,a=this.dot(t);a<0&&(i=-i,s=-s,r=-r,o=-o,a=-a);let l=1-e;if(a<.9995){let c=Math.acos(a),h=Math.sin(c);l=Math.sin(l*c)/h,e=Math.sin(e*c)/h,this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this._onChangeCallback()}else this._x=this._x*l+i*e,this._y=this._y*l+s*e,this._z=this._z*l+r*e,this._w=this._w*l+o*e,this.normalize();return this}slerpQuaternions(t,e,i){return this.copy(t).slerp(e,i)}random(){let t=2*Math.PI*Math.random(),e=2*Math.PI*Math.random(),i=Math.random(),s=Math.sqrt(1-i),r=Math.sqrt(i);return this.set(s*Math.sin(t),s*Math.cos(t),r*Math.sin(e),r*Math.cos(e))}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._w===this._w}fromArray(t,e=0){return this._x=t[e],this._y=t[e+1],this._z=t[e+2],this._w=t[e+3],this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._w,t}fromBufferAttribute(t,e){return this._x=t.getX(e),this._y=t.getY(e),this._z=t.getZ(e),this._w=t.getW(e),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},tu=class tu{constructor(t=0,e=0,i=0){this.x=t,this.y=e,this.z=i}set(t,e,i){return i===void 0&&(i=this.z),this.x=t,this.y=e,this.z=i,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;default:throw new Error("THREE.Vector3: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("THREE.Vector3: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this}multiplyVectors(t,e){return this.x=t.x*e.x,this.y=t.y*e.y,this.z=t.z*e.z,this}applyEuler(t){return this.applyQuaternion(Ju.setFromEuler(t))}applyAxisAngle(t,e){return this.applyQuaternion(Ju.setFromAxisAngle(t,e))}applyMatrix3(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[3]*i+r[6]*s,this.y=r[1]*e+r[4]*i+r[7]*s,this.z=r[2]*e+r[5]*i+r[8]*s,this}applyNormalMatrix(t){return this.applyMatrix3(t).normalize()}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=t.elements,o=1/(r[3]*e+r[7]*i+r[11]*s+r[15]);return this.x=(r[0]*e+r[4]*i+r[8]*s+r[12])*o,this.y=(r[1]*e+r[5]*i+r[9]*s+r[13])*o,this.z=(r[2]*e+r[6]*i+r[10]*s+r[14])*o,this}applyQuaternion(t){let e=this.x,i=this.y,s=this.z,r=t.x,o=t.y,a=t.z,l=t.w,c=2*(o*s-a*i),h=2*(a*e-r*s),d=2*(r*i-o*e);return this.x=e+l*c+o*d-a*h,this.y=i+l*h+a*c-r*d,this.z=s+l*d+r*h-o*c,this}project(t){return this.applyMatrix4(t.matrixWorldInverse).applyMatrix4(t.projectionMatrix)}unproject(t){return this.applyMatrix4(t.projectionMatrixInverse).applyMatrix4(t.matrixWorld)}transformDirection(t){let e=this.x,i=this.y,s=this.z,r=t.elements;return this.x=r[0]*e+r[4]*i+r[8]*s,this.y=r[1]*e+r[5]*i+r[9]*s,this.z=r[2]*e+r[6]*i+r[10]*s,this.normalize()}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this}divideScalar(t){return this.multiplyScalar(1/t)}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this}clamp(t,e){return this.x=Me(this.x,t.x,e.x),this.y=Me(this.y,t.y,e.y),this.z=Me(this.z,t.z,e.z),this}clampScalar(t,e){return this.x=Me(this.x,t,e),this.y=Me(this.y,t,e),this.z=Me(this.z,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Me(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this}cross(t){return this.crossVectors(this,t)}crossVectors(t,e){let i=t.x,s=t.y,r=t.z,o=e.x,a=e.y,l=e.z;return this.x=s*l-r*a,this.y=r*o-i*l,this.z=i*a-s*o,this}projectOnVector(t){let e=t.lengthSq();if(e===0)return this.set(0,0,0);let i=t.dot(this)/e;return this.copy(t).multiplyScalar(i)}projectOnPlane(t){return Hc.copy(this).projectOnVector(t),this.sub(Hc)}reflect(t){return this.sub(Hc.copy(t).multiplyScalar(2*this.dot(t)))}angleTo(t){let e=Math.sqrt(this.lengthSq()*t.lengthSq());if(e===0)return Math.PI/2;let i=this.dot(t)/e;return Math.acos(Me(i,-1,1))}distanceTo(t){return Math.sqrt(this.distanceToSquared(t))}distanceToSquared(t){let e=this.x-t.x,i=this.y-t.y,s=this.z-t.z;return e*e+i*i+s*s}manhattanDistanceTo(t){return Math.abs(this.x-t.x)+Math.abs(this.y-t.y)+Math.abs(this.z-t.z)}setFromSpherical(t){return this.setFromSphericalCoords(t.radius,t.phi,t.theta)}setFromSphericalCoords(t,e,i){let s=Math.sin(e)*t;return this.x=s*Math.sin(i),this.y=Math.cos(e)*t,this.z=s*Math.cos(i),this}setFromCylindrical(t){return this.setFromCylindricalCoords(t.radius,t.theta,t.y)}setFromCylindricalCoords(t,e,i){return this.x=t*Math.sin(e),this.y=i,this.z=t*Math.cos(e),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this}setFromMatrixScale(t){let e=this.setFromMatrixColumn(t,0).length(),i=this.setFromMatrixColumn(t,1).length(),s=this.setFromMatrixColumn(t,2).length();return this.x=e,this.y=i,this.z=s,this}setFromMatrixColumn(t,e){return this.fromArray(t.elements,e*4)}setFromMatrix3Column(t,e){return this.fromArray(t.elements,e*3)}setFromEuler(t){return this.x=t._x,this.y=t._y,this.z=t._z,this}setFromColor(t){return this.x=t.r,this.y=t.g,this.z=t.b,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let t=Math.random()*Math.PI*2,e=Math.random()*2-1,i=Math.sqrt(1-e*e);return this.x=i*Math.cos(t),this.y=e,this.z=i*Math.sin(t),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}};tu.prototype.isVector3=!0;var Y=tu,Hc=new Y,Ju=new yn,eu=class eu{constructor(t,e,i,s,r,o,a,l,c){this.elements=[1,0,0,0,1,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c)}set(t,e,i,s,r,o,a,l,c){let h=this.elements;return h[0]=t,h[1]=s,h[2]=a,h[3]=e,h[4]=r,h[5]=l,h[6]=i,h[7]=o,h[8]=c,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],this}extractBasis(t,e,i){return t.setFromMatrix3Column(this,0),e.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(t){let e=t.elements;return this.set(e[0],e[4],e[8],e[1],e[5],e[9],e[2],e[6],e[10]),this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[3],l=i[6],c=i[1],h=i[4],d=i[7],u=i[2],f=i[5],_=i[8],b=s[0],m=s[3],g=s[6],x=s[1],M=s[4],v=s[7],R=s[2],w=s[5],p=s[8];return r[0]=o*b+a*x+l*R,r[3]=o*m+a*M+l*w,r[6]=o*g+a*v+l*p,r[1]=c*b+h*x+d*R,r[4]=c*m+h*M+d*w,r[7]=c*g+h*v+d*p,r[2]=u*b+f*x+_*R,r[5]=u*m+f*M+_*w,r[8]=u*g+f*v+_*p,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[3]*=t,e[6]*=t,e[1]*=t,e[4]*=t,e[7]*=t,e[2]*=t,e[5]*=t,e[8]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8];return e*o*h-e*a*c-i*r*h+i*a*l+s*r*c-s*o*l}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],d=h*o-a*c,u=a*l-h*r,f=c*r-o*l,_=e*d+i*u+s*f;if(_===0)return this.set(0,0,0,0,0,0,0,0,0);let b=1/_;return t[0]=d*b,t[1]=(s*c-h*i)*b,t[2]=(a*i-s*o)*b,t[3]=u*b,t[4]=(h*e-s*l)*b,t[5]=(s*r-a*e)*b,t[6]=f*b,t[7]=(i*l-c*e)*b,t[8]=(o*e-i*r)*b,this}transpose(){let t,e=this.elements;return t=e[1],e[1]=e[3],e[3]=t,t=e[2],e[2]=e[6],e[6]=t,t=e[5],e[5]=e[7],e[7]=t,this}getNormalMatrix(t){return this.setFromMatrix4(t).invert().transpose()}transposeIntoArray(t){let e=this.elements;return t[0]=e[0],t[1]=e[3],t[2]=e[6],t[3]=e[1],t[4]=e[4],t[5]=e[7],t[6]=e[2],t[7]=e[5],t[8]=e[8],this}setUvTransform(t,e,i,s,r,o,a){let l=Math.cos(r),c=Math.sin(r);return this.set(i*l,i*c,-i*(l*o+c*a)+o+t,-s*c,s*l,-s*(-c*o+l*a)+a+e,0,0,1),this}scale(t,e){return _s("Matrix3: .scale() is deprecated. Use .makeScale() instead."),this.premultiply(Gc.makeScale(t,e)),this}rotate(t){return _s("Matrix3: .rotate() is deprecated. Use .makeRotation() instead."),this.premultiply(Gc.makeRotation(-t)),this}translate(t,e){return _s("Matrix3: .translate() is deprecated. Use .makeTranslation() instead."),this.premultiply(Gc.makeTranslation(t,e)),this}makeTranslation(t,e){return t.isVector2?this.set(1,0,t.x,0,1,t.y,0,0,1):this.set(1,0,t,0,1,e,0,0,1),this}makeRotation(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,i,e,0,0,0,1),this}makeScale(t,e){return this.set(t,0,0,0,e,0,0,0,1),this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<9;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<9;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t}clone(){return new this.constructor().fromArray(this.elements)}};eu.prototype.isMatrix3=!0;var pe=eu,Gc=new pe,Ku=new pe().set(.4123908,.3575843,.1804808,.212639,.7151687,.0721923,.0193308,.1191948,.9505322),Qu=new pe().set(3.2409699,-1.5373832,-.4986108,-.9692436,1.8759675,.0415551,.0556301,-.203977,1.0569715);function om(){let n={enabled:!0,workingColorSpace:Wr,spaces:{},convert:function(s,r,o){return this.enabled===!1||r===o||!r||!o||(this.spaces[r].transfer===De&&(s.r=Si(s.r),s.g=Si(s.g),s.b=Si(s.b)),this.spaces[r].primaries!==this.spaces[o].primaries&&(s.applyMatrix3(this.spaces[r].toXYZ),s.applyMatrix3(this.spaces[o].fromXYZ)),this.spaces[o].transfer===De&&(s.r=ir(s.r),s.g=ir(s.g),s.b=ir(s.b))),s},workingToColorSpace:function(s,r){return this.convert(s,this.workingColorSpace,r)},colorSpaceToWorking:function(s,r){return this.convert(s,r,this.workingColorSpace)},getPrimaries:function(s){return this.spaces[s].primaries},getTransfer:function(s){return s===Ii?Xr:this.spaces[s].transfer},getToneMappingMode:function(s){return this.spaces[s].outputColorSpaceConfig.toneMappingMode||"standard"},getLuminanceCoefficients:function(s,r=this.workingColorSpace){return s.fromArray(this.spaces[r].luminanceCoefficients)},define:function(s){Object.assign(this.spaces,s)},_getMatrix:function(s,r,o){return s.copy(this.spaces[o].fromXYZ).multiply(this.spaces[r].toXYZ)},_getDrawingBufferColorSpace:function(s){return this.spaces[s].outputColorSpaceConfig.drawingBufferColorSpace},_getUnpackColorSpace:function(s=this.workingColorSpace){return this.spaces[s].workingColorSpaceConfig.unpackColorSpace}},t=[.64,.33,.3,.6,.15,.06],e=[.2126,.7152,.0722],i=[.3127,.329];return n.define({[Wr]:{primaries:t,whitePoint:i,transfer:Xr,toXYZ:Ku,fromXYZ:Qu,luminanceCoefficients:e,workingColorSpaceConfig:{unpackColorSpace:gn},outputColorSpaceConfig:{drawingBufferColorSpace:gn}},[gn]:{primaries:t,whitePoint:i,transfer:De,toXYZ:Ku,fromXYZ:Qu,luminanceCoefficients:e,outputColorSpaceConfig:{drawingBufferColorSpace:gn}}}),n}var be=om();function Si(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function ir(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var Vs,Ga=class{static getDataURL(t,e="image/png"){if(/^data:/i.test(t.src)||typeof HTMLCanvasElement>"u")return t.src;let i;if(t instanceof HTMLCanvasElement)i=t;else{Vs===void 0&&(Vs=qr("canvas")),Vs.width=t.width,Vs.height=t.height;let s=Vs.getContext("2d");t instanceof ImageData?s.putImageData(t,0,0):s.drawImage(t,0,0,t.width,t.height),i=Vs}return i.toDataURL(e)}static sRGBToLinear(t){if(typeof HTMLImageElement<"u"&&t instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&t instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&t instanceof ImageBitmap){let e=qr("canvas");e.width=t.width,e.height=t.height;let i=e.getContext("2d");i.drawImage(t,0,0,t.width,t.height);let s=i.getImageData(0,0,t.width,t.height),r=s.data;for(let o=0;o<r.length;o++)r[o]=Si(r[o]/255)*255;return i.putImageData(s,0,0),e}else if(t.data){let e=t.data.slice(0);for(let i=0;i<e.length;i++)e instanceof Uint8Array||e instanceof Uint8ClampedArray?e[i]=Math.floor(Si(e[i]/255)*255):e[i]=Si(e[i]);return{data:e,width:t.width,height:t.height}}else return oe("ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),t}},am=0,xs=class{constructor(t=null){this.isTextureSource=!0,Object.defineProperty(this,"id",{value:am++}),this.uuid=_r(),this.data=t,this.dataReady=!0,this.version=0}getSize(t){let e=this.data;return typeof HTMLVideoElement<"u"&&e instanceof HTMLVideoElement?t.set(e.videoWidth,e.videoHeight,0):typeof VideoFrame<"u"&&e instanceof VideoFrame?t.set(e.displayWidth,e.displayHeight,0):e!==null?t.set(e.width||0,e.height||0,e.depth||0):t.set(0,0,0),t}set needsUpdate(t){t===!0&&this.version++}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.images[this.uuid]!==void 0)return t.images[this.uuid];let i={uuid:this.uuid,url:""},s=this.data;if(s!==null){let r;if(Array.isArray(s)){r=[];for(let o=0,a=s.length;o<a;o++)s[o].isDataTexture?r.push(Vc(s[o].image)):r.push(Vc(s[o]))}else r=Vc(s);i.url=r}return e||(t.images[this.uuid]=i),i}};function Vc(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?Ga.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(oe("Texture: Unable to serialize Texture."),{})}var lm=0,Wc=new Y,pn=class n extends si{constructor(t=n.DEFAULT_IMAGE,e=n.DEFAULT_MAPPING,i=ni,s=ni,r=_n,o=Ci,a=Jn,l=Mn,c=n.DEFAULT_ANISOTROPY,h=Ii){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:lm++}),this.uuid=_r(),this.name="",this.source=new xs(t),this.mipmaps=[],this.mapping=e,this.channel=0,this.wrapS=i,this.wrapT=s,this.magFilter=r,this.minFilter=o,this.anisotropy=c,this.format=a,this.internalFormat=null,this.type=l,this.offset=new wt(0,0),this.repeat=new wt(1,1),this.center=new wt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new pe,this.generateMipmaps=!0,this.mipmapsAutoUpdate=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=h,this.userData={},this.updateRanges=[],this.version=0,this.onUpdate=null,this.renderTarget=null,this.isRenderTargetTexture=!1,this.isArrayTexture=!!(t&&t.depth&&t.depth>1),this.pmremVersion=0,this.isPMREMTexture=!1,this.normalized=!1}get width(){return this.source.getSize(Wc).x}get height(){return this.source.getSize(Wc).y}get depth(){return this.source.getSize(Wc).z}get image(){return this.source.data}set image(t){this.source.data=t}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}clone(){return new this.constructor().copy(this)}copy(t){return this.name=t.name,this.source=t.source,this.mipmaps=t.mipmaps.slice(0),this.mapping=t.mapping,this.channel=t.channel,this.wrapS=t.wrapS,this.wrapT=t.wrapT,this.magFilter=t.magFilter,this.minFilter=t.minFilter,this.anisotropy=t.anisotropy,this.format=t.format,this.internalFormat=t.internalFormat,this.type=t.type,this.normalized=t.normalized,this.offset.copy(t.offset),this.repeat.copy(t.repeat),this.center.copy(t.center),this.rotation=t.rotation,this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrix.copy(t.matrix),this.generateMipmaps=t.generateMipmaps,this.mipmapsAutoUpdate=t.mipmapsAutoUpdate,this.premultiplyAlpha=t.premultiplyAlpha,this.flipY=t.flipY,this.unpackAlignment=t.unpackAlignment,this.colorSpace=t.colorSpace,this.renderTarget=t.renderTarget,this.isRenderTargetTexture=t.isRenderTargetTexture,this.isPMREMTexture=t.isPMREMTexture,this.isArrayTexture=t.isArrayTexture,this.userData=JSON.parse(JSON.stringify(t.userData)),this.needsUpdate=!0,this}setValues(t){for(let e in t){let i=t[e];if(i===void 0){oe(`Texture.setValues(): parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){oe(`Texture.setValues(): property '${e}' does not exist.`);continue}s&&i&&s.isVector2&&i.isVector2||s&&i&&s.isVector3&&i.isVector3||s&&i&&s.isMatrix3&&i.isMatrix3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";if(!e&&t.textures[this.uuid]!==void 0)return t.textures[this.uuid];let i={metadata:{version:4.7,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(t).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,normalized:this.normalized,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,mipmapsAutoUpdate:this.mipmapsAutoUpdate,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),e||(t.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(t){if(this.mapping!==Uh)return t;if(t.applyMatrix3(this.matrix),t.x<0||t.x>1)switch(this.wrapS){case rr:t.x=t.x-Math.floor(t.x);break;case ni:t.x=t.x<0?0:1;break;case ka:Math.abs(Math.floor(t.x)%2)===1?t.x=Math.ceil(t.x)-t.x:t.x=t.x-Math.floor(t.x);break}if(t.y<0||t.y>1)switch(this.wrapT){case rr:t.y=t.y-Math.floor(t.y);break;case ni:t.y=t.y<0?0:1;break;case ka:Math.abs(Math.floor(t.y)%2)===1?t.y=Math.ceil(t.y)-t.y:t.y=t.y-Math.floor(t.y);break}return this.flipY&&(t.y=1-t.y),t}set needsUpdate(t){t===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(t){t===!0&&this.pmremVersion++}};pn.DEFAULT_IMAGE=null;pn.DEFAULT_MAPPING=Uh;pn.DEFAULT_ANISOTROPY=1;var nu=class nu{constructor(t=0,e=0,i=0,s=1){this.x=t,this.y=e,this.z=i,this.w=s}get width(){return this.z}set width(t){this.z=t}get height(){return this.w}set height(t){this.w=t}set(t,e,i,s){return this.x=t,this.y=e,this.z=i,this.w=s,this}setScalar(t){return this.x=t,this.y=t,this.z=t,this.w=t,this}setX(t){return this.x=t,this}setY(t){return this.y=t,this}setZ(t){return this.z=t,this}setW(t){return this.w=t,this}setComponent(t,e){switch(t){case 0:this.x=e;break;case 1:this.y=e;break;case 2:this.z=e;break;case 3:this.w=e;break;default:throw new Error("THREE.Vector4: index is out of range: "+t)}return this}getComponent(t){switch(t){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("THREE.Vector4: index is out of range: "+t)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(t){return this.x=t.x,this.y=t.y,this.z=t.z,this.w=t.w!==void 0?t.w:1,this}add(t){return this.x+=t.x,this.y+=t.y,this.z+=t.z,this.w+=t.w,this}addScalar(t){return this.x+=t,this.y+=t,this.z+=t,this.w+=t,this}addVectors(t,e){return this.x=t.x+e.x,this.y=t.y+e.y,this.z=t.z+e.z,this.w=t.w+e.w,this}addScaledVector(t,e){return this.x+=t.x*e,this.y+=t.y*e,this.z+=t.z*e,this.w+=t.w*e,this}sub(t){return this.x-=t.x,this.y-=t.y,this.z-=t.z,this.w-=t.w,this}subScalar(t){return this.x-=t,this.y-=t,this.z-=t,this.w-=t,this}subVectors(t,e){return this.x=t.x-e.x,this.y=t.y-e.y,this.z=t.z-e.z,this.w=t.w-e.w,this}multiply(t){return this.x*=t.x,this.y*=t.y,this.z*=t.z,this.w*=t.w,this}multiplyScalar(t){return this.x*=t,this.y*=t,this.z*=t,this.w*=t,this}applyMatrix4(t){let e=this.x,i=this.y,s=this.z,r=this.w,o=t.elements;return this.x=o[0]*e+o[4]*i+o[8]*s+o[12]*r,this.y=o[1]*e+o[5]*i+o[9]*s+o[13]*r,this.z=o[2]*e+o[6]*i+o[10]*s+o[14]*r,this.w=o[3]*e+o[7]*i+o[11]*s+o[15]*r,this}divide(t){return this.x/=t.x,this.y/=t.y,this.z/=t.z,this.w/=t.w,this}divideScalar(t){return this.multiplyScalar(1/t)}setAxisAngleFromQuaternion(t){this.w=2*Math.acos(t.w);let e=Math.sqrt(1-t.w*t.w);return e<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=t.x/e,this.y=t.y/e,this.z=t.z/e),this}setAxisAngleFromRotationMatrix(t){let e,i,s,r,l=t.elements,c=l[0],h=l[4],d=l[8],u=l[1],f=l[5],_=l[9],b=l[2],m=l[6],g=l[10];if(Math.abs(h-u)<.01&&Math.abs(d-b)<.01&&Math.abs(_-m)<.01){if(Math.abs(h+u)<.1&&Math.abs(d+b)<.1&&Math.abs(_+m)<.1&&Math.abs(c+f+g-3)<.1)return this.set(1,0,0,0),this;e=Math.PI;let M=(c+1)/2,v=(f+1)/2,R=(g+1)/2,w=(h+u)/4,p=(d+b)/4,y=(_+m)/4;return M>v&&M>R?M<.01?(i=0,s=.707106781,r=.707106781):(i=Math.sqrt(M),s=w/i,r=p/i):v>R?v<.01?(i=.707106781,s=0,r=.707106781):(s=Math.sqrt(v),i=w/s,r=y/s):R<.01?(i=.707106781,s=.707106781,r=0):(r=Math.sqrt(R),i=p/r,s=y/r),this.set(i,s,r,e),this}let x=Math.sqrt((m-_)*(m-_)+(d-b)*(d-b)+(u-h)*(u-h));return Math.abs(x)<.001&&(x=1),this.x=(m-_)/x,this.y=(d-b)/x,this.z=(u-h)/x,this.w=Math.acos((c+f+g-1)/2),this}setFromMatrixPosition(t){let e=t.elements;return this.x=e[12],this.y=e[13],this.z=e[14],this.w=e[15],this}min(t){return this.x=Math.min(this.x,t.x),this.y=Math.min(this.y,t.y),this.z=Math.min(this.z,t.z),this.w=Math.min(this.w,t.w),this}max(t){return this.x=Math.max(this.x,t.x),this.y=Math.max(this.y,t.y),this.z=Math.max(this.z,t.z),this.w=Math.max(this.w,t.w),this}clamp(t,e){return this.x=Me(this.x,t.x,e.x),this.y=Me(this.y,t.y,e.y),this.z=Me(this.z,t.z,e.z),this.w=Me(this.w,t.w,e.w),this}clampScalar(t,e){return this.x=Me(this.x,t,e),this.y=Me(this.y,t,e),this.z=Me(this.z,t,e),this.w=Me(this.w,t,e),this}clampLength(t,e){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Me(i,t,e))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(t){return this.x*t.x+this.y*t.y+this.z*t.z+this.w*t.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(t){return this.normalize().multiplyScalar(t)}lerp(t,e){return this.x+=(t.x-this.x)*e,this.y+=(t.y-this.y)*e,this.z+=(t.z-this.z)*e,this.w+=(t.w-this.w)*e,this}lerpVectors(t,e,i){return this.x=t.x+(e.x-t.x)*i,this.y=t.y+(e.y-t.y)*i,this.z=t.z+(e.z-t.z)*i,this.w=t.w+(e.w-t.w)*i,this}equals(t){return t.x===this.x&&t.y===this.y&&t.z===this.z&&t.w===this.w}fromArray(t,e=0){return this.x=t[e],this.y=t[e+1],this.z=t[e+2],this.w=t[e+3],this}toArray(t=[],e=0){return t[e]=this.x,t[e+1]=this.y,t[e+2]=this.z,t[e+3]=this.w,t}fromBufferAttribute(t,e){return this.x=t.getX(e),this.y=t.getY(e),this.z=t.getZ(e),this.w=t.getW(e),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}};nu.prototype.isVector4=!0;var Ge=nu,Va=class extends si{constructor(t=1,e=1,i={}){super(),i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:_n,depthBuffer:!0,stencilBuffer:!1,resolveColorBuffer:!0,resolveDepthBuffer:!0,resolveStencilBuffer:!0,storeMultisampledColorBuffer:!0,storeMultisampledDepthBuffer:!0,storeMultisampledStencilBuffer:!0,depthTexture:null,samples:0,count:1,depth:1,multiview:!1,useArrayDepthTexture:!1},i),this.isRenderTarget=!0,this.width=t,this.height=e,this.depth=i.depth,this.scissor=new Ge(0,0,t,e),this.scissorTest=!1,this.viewport=new Ge(0,0,t,e),this.textures=[];let s=i.count;for(let r=0;r<s;r++)this.textures[r]=new pn({width:t,height:e,depth:i.depth}),this.textures[r].isRenderTargetTexture=!0,this.textures[r].renderTarget=this;this._setTextureOptions(i),this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveColorBuffer=i.resolveColorBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.storeMultisampledColorBuffer=i.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=i.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=i.storeMultisampledStencilBuffer,this._depthTexture=null,this.depthTexture=i.depthTexture,this.samples=i.samples,this.multiview=i.multiview,this.useArrayDepthTexture=i.useArrayDepthTexture}_setTextureOptions(t={}){let e={minFilter:_n,generateMipmaps:!1,flipY:!1,internalFormat:null};t.mapping!==void 0&&(e.mapping=t.mapping),t.wrapS!==void 0&&(e.wrapS=t.wrapS),t.wrapT!==void 0&&(e.wrapT=t.wrapT),t.wrapR!==void 0&&(e.wrapR=t.wrapR),t.magFilter!==void 0&&(e.magFilter=t.magFilter),t.minFilter!==void 0&&(e.minFilter=t.minFilter),t.format!==void 0&&(e.format=t.format),t.type!==void 0&&(e.type=t.type),t.anisotropy!==void 0&&(e.anisotropy=t.anisotropy),t.colorSpace!==void 0&&(e.colorSpace=t.colorSpace),t.flipY!==void 0&&(e.flipY=t.flipY),t.generateMipmaps!==void 0&&(e.generateMipmaps=t.generateMipmaps),t.mipmapsAutoUpdate!==void 0&&(e.mipmapsAutoUpdate=t.mipmapsAutoUpdate),t.internalFormat!==void 0&&(e.internalFormat=t.internalFormat);for(let i=0;i<this.textures.length;i++)this.textures[i].setValues(e)}get texture(){return this.textures[0]}set texture(t){this.textures[0]=t}set depthTexture(t){this._depthTexture!==null&&this._depthTexture.renderTarget===this&&(this._depthTexture.renderTarget=null),t!==null&&t.renderTarget===null&&(t.renderTarget=this),this._depthTexture=t}get depthTexture(){return this._depthTexture}setSize(t,e,i=1){if(this.width!==t||this.height!==e||this.depth!==i){this.width=t,this.height=e,this.depth=i;for(let s=0,r=this.textures.length;s<r;s++)this.textures[s].image.width=t,this.textures[s].image.height=e,this.textures[s].image.depth=i,this.textures[s].isData3DTexture!==!0&&(this.textures[s].isArrayTexture=this.textures[s].image.depth>1);this.dispose()}this.viewport.set(0,0,t,e),this.scissor.set(0,0,t,e)}clone(){return new this.constructor().copy(this)}copy(t){this.width=t.width,this.height=t.height,this.depth=t.depth,this.scissor.copy(t.scissor),this.scissorTest=t.scissorTest,this.viewport.copy(t.viewport),this.textures.length=0;for(let e=0,i=t.textures.length;e<i;e++){this.textures[e]=t.textures[e].clone(),this.textures[e].isRenderTargetTexture=!0,this.textures[e].renderTarget=this;let s=Object.assign({},t.textures[e].image);this.textures[e].source=new xs(s)}if(this.depthBuffer=t.depthBuffer,this.stencilBuffer=t.stencilBuffer,this.resolveColorBuffer=t.resolveColorBuffer,this.resolveDepthBuffer=t.resolveDepthBuffer,this.resolveStencilBuffer=t.resolveStencilBuffer,this.storeMultisampledColorBuffer=t.storeMultisampledColorBuffer,this.storeMultisampledDepthBuffer=t.storeMultisampledDepthBuffer,this.storeMultisampledStencilBuffer=t.storeMultisampledStencilBuffer,t.depthTexture!==null)if(t.depthTexture.renderTarget===t){let e=t.depthTexture.clone();e.renderTarget=null,this.depthTexture=e}else this.depthTexture=t.depthTexture;else this.depthTexture=null;return this.samples=t.samples,this.multiview=t.multiview,this.useArrayDepthTexture=t.useArrayDepthTexture,this}dispose(){this.dispatchEvent({type:"dispose"})}},An=class extends Va{constructor(t=1,e=1,i={}){super(t,e,i),this.isWebGLRenderTarget=!0}},Yr=class extends pn{constructor(t=null,e=1,i=1,s=1){super(null),this.isDataArrayTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=qe,this.minFilter=qe,this.wrapR=ni,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}addLayerUpdate(t){this.layerUpdates.add(t)}clearLayerUpdates(){this.layerUpdates.clear()}};var Wa=class extends pn{constructor(t=null,e=1,i=1,s=1){super(null),this.isData3DTexture=!0,this.image={data:t,width:e,height:i,depth:s},this.magFilter=qe,this.minFilter=qe,this.wrapR=ni,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}copy(t){return super.copy(t),this.wrapR=t.wrapR,this}};var fl=class fl{constructor(t,e,i,s,r,o,a,l,c,h,d,u,f,_,b,m){this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],t!==void 0&&this.set(t,e,i,s,r,o,a,l,c,h,d,u,f,_,b,m)}set(t,e,i,s,r,o,a,l,c,h,d,u,f,_,b,m){let g=this.elements;return g[0]=t,g[4]=e,g[8]=i,g[12]=s,g[1]=r,g[5]=o,g[9]=a,g[13]=l,g[2]=c,g[6]=h,g[10]=d,g[14]=u,g[3]=f,g[7]=_,g[11]=b,g[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new fl().fromArray(this.elements)}copy(t){let e=this.elements,i=t.elements;return e[0]=i[0],e[1]=i[1],e[2]=i[2],e[3]=i[3],e[4]=i[4],e[5]=i[5],e[6]=i[6],e[7]=i[7],e[8]=i[8],e[9]=i[9],e[10]=i[10],e[11]=i[11],e[12]=i[12],e[13]=i[13],e[14]=i[14],e[15]=i[15],this}copyPosition(t){let e=this.elements,i=t.elements;return e[12]=i[12],e[13]=i[13],e[14]=i[14],this}setFromMatrix3(t){let e=t.elements;return this.set(e[0],e[3],e[6],0,e[1],e[4],e[7],0,e[2],e[5],e[8],0,0,0,0,1),this}extractBasis(t,e,i){return this.determinantAffine()===0?(t.set(1,0,0),e.set(0,1,0),i.set(0,0,1),this):(t.setFromMatrixColumn(this,0),e.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this)}makeBasis(t,e,i){return this.set(t.x,e.x,i.x,0,t.y,e.y,i.y,0,t.z,e.z,i.z,0,0,0,0,1),this}extractRotation(t){if(t.determinantAffine()===0)return this.identity();let e=this.elements,i=t.elements,s=1/Ws.setFromMatrixColumn(t,0).length(),r=1/Ws.setFromMatrixColumn(t,1).length(),o=1/Ws.setFromMatrixColumn(t,2).length();return e[0]=i[0]*s,e[1]=i[1]*s,e[2]=i[2]*s,e[3]=0,e[4]=i[4]*r,e[5]=i[5]*r,e[6]=i[6]*r,e[7]=0,e[8]=i[8]*o,e[9]=i[9]*o,e[10]=i[10]*o,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromEuler(t){let e=this.elements,i=t.x,s=t.y,r=t.z,o=Math.cos(i),a=Math.sin(i),l=Math.cos(s),c=Math.sin(s),h=Math.cos(r),d=Math.sin(r);if(t.order==="XYZ"){let u=o*h,f=o*d,_=a*h,b=a*d;e[0]=l*h,e[4]=-l*d,e[8]=c,e[1]=f+_*c,e[5]=u-b*c,e[9]=-a*l,e[2]=b-u*c,e[6]=_+f*c,e[10]=o*l}else if(t.order==="YXZ"){let u=l*h,f=l*d,_=c*h,b=c*d;e[0]=u+b*a,e[4]=_*a-f,e[8]=o*c,e[1]=o*d,e[5]=o*h,e[9]=-a,e[2]=f*a-_,e[6]=b+u*a,e[10]=o*l}else if(t.order==="ZXY"){let u=l*h,f=l*d,_=c*h,b=c*d;e[0]=u-b*a,e[4]=-o*d,e[8]=_+f*a,e[1]=f+_*a,e[5]=o*h,e[9]=b-u*a,e[2]=-o*c,e[6]=a,e[10]=o*l}else if(t.order==="ZYX"){let u=o*h,f=o*d,_=a*h,b=a*d;e[0]=l*h,e[4]=_*c-f,e[8]=u*c+b,e[1]=l*d,e[5]=b*c+u,e[9]=f*c-_,e[2]=-c,e[6]=a*l,e[10]=o*l}else if(t.order==="YZX"){let u=o*l,f=o*c,_=a*l,b=a*c;e[0]=l*h,e[4]=b-u*d,e[8]=_*d+f,e[1]=d,e[5]=o*h,e[9]=-a*h,e[2]=-c*h,e[6]=f*d+_,e[10]=u-b*d}else if(t.order==="XZY"){let u=o*l,f=o*c,_=a*l,b=a*c;e[0]=l*h,e[4]=-d,e[8]=c*h,e[1]=u*d+b,e[5]=o*h,e[9]=f*d-_,e[2]=_*d-f,e[6]=a*h,e[10]=b*d+u}return e[3]=0,e[7]=0,e[11]=0,e[12]=0,e[13]=0,e[14]=0,e[15]=1,this}makeRotationFromQuaternion(t){return this.compose(cm,t,hm)}lookAt(t,e,i){let s=this.elements;return wn.subVectors(t,e),wn.lengthSq()===0&&(wn.z=1),wn.normalize(),Hi.crossVectors(i,wn),Hi.lengthSq()===0&&(Math.abs(i.z)===1?wn.x+=1e-4:wn.z+=1e-4,wn.normalize(),Hi.crossVectors(i,wn)),Hi.normalize(),aa.crossVectors(wn,Hi),s[0]=Hi.x,s[4]=aa.x,s[8]=wn.x,s[1]=Hi.y,s[5]=aa.y,s[9]=wn.y,s[2]=Hi.z,s[6]=aa.z,s[10]=wn.z,this}multiply(t){return this.multiplyMatrices(this,t)}premultiply(t){return this.multiplyMatrices(t,this)}multiplyMatrices(t,e){let i=t.elements,s=e.elements,r=this.elements,o=i[0],a=i[4],l=i[8],c=i[12],h=i[1],d=i[5],u=i[9],f=i[13],_=i[2],b=i[6],m=i[10],g=i[14],x=i[3],M=i[7],v=i[11],R=i[15],w=s[0],p=s[4],y=s[8],E=s[12],A=s[1],C=s[5],F=s[9],H=s[13],L=s[2],O=s[6],G=s[10],U=s[14],X=s[3],B=s[7],W=s[11],j=s[15];return r[0]=o*w+a*A+l*L+c*X,r[4]=o*p+a*C+l*O+c*B,r[8]=o*y+a*F+l*G+c*W,r[12]=o*E+a*H+l*U+c*j,r[1]=h*w+d*A+u*L+f*X,r[5]=h*p+d*C+u*O+f*B,r[9]=h*y+d*F+u*G+f*W,r[13]=h*E+d*H+u*U+f*j,r[2]=_*w+b*A+m*L+g*X,r[6]=_*p+b*C+m*O+g*B,r[10]=_*y+b*F+m*G+g*W,r[14]=_*E+b*H+m*U+g*j,r[3]=x*w+M*A+v*L+R*X,r[7]=x*p+M*C+v*O+R*B,r[11]=x*y+M*F+v*G+R*W,r[15]=x*E+M*H+v*U+R*j,this}multiplyScalar(t){let e=this.elements;return e[0]*=t,e[4]*=t,e[8]*=t,e[12]*=t,e[1]*=t,e[5]*=t,e[9]*=t,e[13]*=t,e[2]*=t,e[6]*=t,e[10]*=t,e[14]*=t,e[3]*=t,e[7]*=t,e[11]*=t,e[15]*=t,this}determinant(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[12],o=t[1],a=t[5],l=t[9],c=t[13],h=t[2],d=t[6],u=t[10],f=t[14],_=t[3],b=t[7],m=t[11],g=t[15],x=l*f-c*u,M=a*f-c*d,v=a*u-l*d,R=o*f-c*h,w=o*u-l*h,p=o*d-a*h;return e*(b*x-m*M+g*v)-i*(_*x-m*R+g*w)+s*(_*M-b*R+g*p)-r*(_*v-b*w+m*p)}determinantAffine(){let t=this.elements,e=t[0],i=t[4],s=t[8],r=t[1],o=t[5],a=t[9],l=t[2],c=t[6],h=t[10];return e*(o*h-a*c)-i*(r*h-a*l)+s*(r*c-o*l)}transpose(){let t=this.elements,e;return e=t[1],t[1]=t[4],t[4]=e,e=t[2],t[2]=t[8],t[8]=e,e=t[6],t[6]=t[9],t[9]=e,e=t[3],t[3]=t[12],t[12]=e,e=t[7],t[7]=t[13],t[13]=e,e=t[11],t[11]=t[14],t[14]=e,this}setPosition(t,e,i){let s=this.elements;return t.isVector3?(s[12]=t.x,s[13]=t.y,s[14]=t.z):(s[12]=t,s[13]=e,s[14]=i),this}invert(){let t=this.elements,e=t[0],i=t[1],s=t[2],r=t[3],o=t[4],a=t[5],l=t[6],c=t[7],h=t[8],d=t[9],u=t[10],f=t[11],_=t[12],b=t[13],m=t[14],g=t[15],x=e*a-i*o,M=e*l-s*o,v=e*c-r*o,R=i*l-s*a,w=i*c-r*a,p=s*c-r*l,y=h*b-d*_,E=h*m-u*_,A=h*g-f*_,C=d*m-u*b,F=d*g-f*b,H=u*g-f*m,L=x*H-M*F+v*C+R*A-w*E+p*y;if(L===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let O=1/L;return t[0]=(a*H-l*F+c*C)*O,t[1]=(s*F-i*H-r*C)*O,t[2]=(b*p-m*w+g*R)*O,t[3]=(u*w-d*p-f*R)*O,t[4]=(l*A-o*H-c*E)*O,t[5]=(e*H-s*A+r*E)*O,t[6]=(m*v-_*p-g*M)*O,t[7]=(h*p-u*v+f*M)*O,t[8]=(o*F-a*A+c*y)*O,t[9]=(i*A-e*F-r*y)*O,t[10]=(_*w-b*v+g*x)*O,t[11]=(d*v-h*w-f*x)*O,t[12]=(a*E-o*C-l*y)*O,t[13]=(e*C-i*E+s*y)*O,t[14]=(b*M-_*R-m*x)*O,t[15]=(h*R-d*M+u*x)*O,this}scale(t){let e=this.elements,i=t.x,s=t.y,r=t.z;return e[0]*=i,e[4]*=s,e[8]*=r,e[1]*=i,e[5]*=s,e[9]*=r,e[2]*=i,e[6]*=s,e[10]*=r,e[3]*=i,e[7]*=s,e[11]*=r,this}getMaxScaleOnAxis(){let t=this.elements,e=t[0]*t[0]+t[1]*t[1]+t[2]*t[2],i=t[4]*t[4]+t[5]*t[5]+t[6]*t[6],s=t[8]*t[8]+t[9]*t[9]+t[10]*t[10];return Math.sqrt(Math.max(e,i,s))}makeTranslation(t,e,i){return t.isVector3?this.set(1,0,0,t.x,0,1,0,t.y,0,0,1,t.z,0,0,0,1):this.set(1,0,0,t,0,1,0,e,0,0,1,i,0,0,0,1),this}makeRotationX(t){let e=Math.cos(t),i=Math.sin(t);return this.set(1,0,0,0,0,e,-i,0,0,i,e,0,0,0,0,1),this}makeRotationY(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,0,i,0,0,1,0,0,-i,0,e,0,0,0,0,1),this}makeRotationZ(t){let e=Math.cos(t),i=Math.sin(t);return this.set(e,-i,0,0,i,e,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(t,e){let i=Math.cos(e),s=Math.sin(e),r=1-i,o=t.x,a=t.y,l=t.z,c=r*o,h=r*a;return this.set(c*o+i,c*a-s*l,c*l+s*a,0,c*a+s*l,h*a+i,h*l-s*o,0,c*l-s*a,h*l+s*o,r*l*l+i,0,0,0,0,1),this}makeScale(t,e,i){return this.set(t,0,0,0,0,e,0,0,0,0,i,0,0,0,0,1),this}makeShear(t,e,i,s,r,o){return this.set(1,i,r,0,t,1,o,0,e,s,1,0,0,0,0,1),this}compose(t,e,i){let s=this.elements,r=e._x,o=e._y,a=e._z,l=e._w,c=r+r,h=o+o,d=a+a,u=r*c,f=r*h,_=r*d,b=o*h,m=o*d,g=a*d,x=l*c,M=l*h,v=l*d,R=i.x,w=i.y,p=i.z;return s[0]=(1-(b+g))*R,s[1]=(f+v)*R,s[2]=(_-M)*R,s[3]=0,s[4]=(f-v)*w,s[5]=(1-(u+g))*w,s[6]=(m+x)*w,s[7]=0,s[8]=(_+M)*p,s[9]=(m-x)*p,s[10]=(1-(u+b))*p,s[11]=0,s[12]=t.x,s[13]=t.y,s[14]=t.z,s[15]=1,this}decompose(t,e,i){let s=this.elements;t.x=s[12],t.y=s[13],t.z=s[14];let r=this.determinantAffine();if(r===0)return i.set(1,1,1),e.identity(),this;let o=Ws.set(s[0],s[1],s[2]).length(),a=Ws.set(s[4],s[5],s[6]).length(),l=Ws.set(s[8],s[9],s[10]).length();r<0&&(o=-o),Vn.copy(this);let c=1/o,h=1/a,d=1/l;return Vn.elements[0]*=c,Vn.elements[1]*=c,Vn.elements[2]*=c,Vn.elements[4]*=h,Vn.elements[5]*=h,Vn.elements[6]*=h,Vn.elements[8]*=d,Vn.elements[9]*=d,Vn.elements[10]*=d,e.setFromRotationMatrix(Vn),i.x=o,i.y=a,i.z=l,this}makePerspective(t,e,i,s,r,o,a=Bn,l=!1){let c=this.elements,h=2*r/(e-t),d=2*r/(i-s),u=(e+t)/(e-t),f=(i+s)/(i-s),_,b;if(l)_=r/(o-r),b=o*r/(o-r);else if(a===Bn)_=-(o+r)/(o-r),b=-2*o*r/(o-r);else if(a===or)_=-o/(o-r),b=-o*r/(o-r);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=u,c[12]=0,c[1]=0,c[5]=d,c[9]=f,c[13]=0,c[2]=0,c[6]=0,c[10]=_,c[14]=b,c[3]=0,c[7]=0,c[11]=-1,c[15]=0,this}makeOrthographic(t,e,i,s,r,o,a=Bn,l=!1){let c=this.elements,h=2/(e-t),d=2/(i-s),u=-(e+t)/(e-t),f=-(i+s)/(i-s),_,b;if(l)_=1/(o-r),b=o/(o-r);else if(a===Bn)_=-2/(o-r),b=-(o+r)/(o-r);else if(a===or)_=-1/(o-r),b=-r/(o-r);else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return c[0]=h,c[4]=0,c[8]=0,c[12]=u,c[1]=0,c[5]=d,c[9]=0,c[13]=f,c[2]=0,c[6]=0,c[10]=_,c[14]=b,c[3]=0,c[7]=0,c[11]=0,c[15]=1,this}equals(t){let e=this.elements,i=t.elements;for(let s=0;s<16;s++)if(e[s]!==i[s])return!1;return!0}fromArray(t,e=0){for(let i=0;i<16;i++)this.elements[i]=t[i+e];return this}toArray(t=[],e=0){let i=this.elements;return t[e]=i[0],t[e+1]=i[1],t[e+2]=i[2],t[e+3]=i[3],t[e+4]=i[4],t[e+5]=i[5],t[e+6]=i[6],t[e+7]=i[7],t[e+8]=i[8],t[e+9]=i[9],t[e+10]=i[10],t[e+11]=i[11],t[e+12]=i[12],t[e+13]=i[13],t[e+14]=i[14],t[e+15]=i[15],t}};fl.prototype.isMatrix4=!0;var Ue=fl,Ws=new Y,Vn=new Ue,cm=new Y(0,0,0),hm=new Y(1,1,1),Hi=new Y,aa=new Y,wn=new Y,ju=new Ue,tf=new yn,kn=class n{constructor(t=0,e=0,i=0,s=n.DEFAULT_ORDER){this.isEuler=!0,this._x=t,this._y=e,this._z=i,this._order=s}get x(){return this._x}set x(t){this._x=t,this._onChangeCallback()}get y(){return this._y}set y(t){this._y=t,this._onChangeCallback()}get z(){return this._z}set z(t){this._z=t,this._onChangeCallback()}get order(){return this._order}set order(t){this._order=t,this._onChangeCallback()}set(t,e,i,s=this._order){return this._x=t,this._y=e,this._z=i,this._order=s,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(t){return this._x=t._x,this._y=t._y,this._z=t._z,this._order=t._order,this._onChangeCallback(),this}setFromRotationMatrix(t,e=this._order,i=!0){let s=t.elements,r=s[0],o=s[4],a=s[8],l=s[1],c=s[5],h=s[9],d=s[2],u=s[6],f=s[10];switch(e){case"XYZ":this._y=Math.asin(Me(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-h,f),this._z=Math.atan2(-o,r)):(this._x=Math.atan2(u,c),this._z=0);break;case"YXZ":this._x=Math.asin(-Me(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(a,f),this._z=Math.atan2(l,c)):(this._y=Math.atan2(-d,r),this._z=0);break;case"ZXY":this._x=Math.asin(Me(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(-d,f),this._z=Math.atan2(-o,c)):(this._y=0,this._z=Math.atan2(l,r));break;case"ZYX":this._y=Math.asin(-Me(d,-1,1)),Math.abs(d)<.9999999?(this._x=Math.atan2(u,f),this._z=Math.atan2(l,r)):(this._x=0,this._z=Math.atan2(-o,c));break;case"YZX":this._z=Math.asin(Me(l,-1,1)),Math.abs(l)<.9999999?(this._x=Math.atan2(-h,c),this._y=Math.atan2(-d,r)):(this._x=0,this._y=Math.atan2(a,f));break;case"XZY":this._z=Math.asin(-Me(o,-1,1)),Math.abs(o)<.9999999?(this._x=Math.atan2(u,c),this._y=Math.atan2(a,r)):(this._x=Math.atan2(-h,f),this._y=0);break;default:oe("Euler: .setFromRotationMatrix() encountered an unknown order: "+e)}return this._order=e,i===!0&&this._onChangeCallback(),this}setFromQuaternion(t,e,i){return ju.makeRotationFromQuaternion(t),this.setFromRotationMatrix(ju,e,i)}setFromVector3(t,e=this._order){return this.set(t.x,t.y,t.z,e)}reorder(t){return tf.setFromEuler(this),this.setFromQuaternion(tf,t)}equals(t){return t._x===this._x&&t._y===this._y&&t._z===this._z&&t._order===this._order}fromArray(t){return this._x=t[0],this._y=t[1],this._z=t[2],t[3]!==void 0&&(this._order=t[3]),this._onChangeCallback(),this}toArray(t=[],e=0){return t[e]=this._x,t[e+1]=this._y,t[e+2]=this._z,t[e+3]=this._order,t}_onChange(t){return this._onChangeCallback=t,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};kn.DEFAULT_ORDER="XYZ";var lr=class{constructor(){this.mask=1}set(t){this.mask=(1<<t|0)>>>0}enable(t){this.mask|=1<<t|0}enableAll(){this.mask=-1}toggle(t){this.mask^=1<<t|0}disable(t){this.mask&=~(1<<t|0)}disableAll(){this.mask=0}test(t){return(this.mask&t.mask)!==0}isEnabled(t){return(this.mask&(1<<t|0))!==0}},um=0,ef=new Y,Xs=new yn,gi=new Ue,la=new Y,Nr=new Y,fm=new Y,dm=new yn,nf=new Y(1,0,0),sf=new Y(0,1,0),rf=new Y(0,0,1),of={type:"added"},pm={type:"removed"},qs={type:"childadded",child:null},Xc={type:"childremoved",child:null},Qe=class n extends si{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:um++}),this.uuid=_r(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let t=new Y,e=new kn,i=new yn,s=new Y(1,1,1);function r(){i.setFromEuler(e,!1)}function o(){e.setFromQuaternion(i,void 0,!1)}e._onChange(r),i._onChange(o),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:t},rotation:{configurable:!0,enumerable:!0,value:e},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:s},modelViewMatrix:{value:new Ue},normalMatrix:{value:new pe}}),this.matrix=new Ue,this.matrixWorld=new Ue,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new lr,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.customDepthMaterial=void 0,this.customDistanceMaterial=void 0,this.static=!1,this.userData={},this.pivot=null}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(t){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(t),this.matrix.decompose(this.position,this.quaternion,this.scale),this.pivot!==null&&this.position.copy(this.pivot).applyMatrix4(this.matrix).sub(this.pivot)}applyQuaternion(t){return this.quaternion.premultiply(t),this}setRotationFromAxisAngle(t,e){this.quaternion.setFromAxisAngle(t,e)}setRotationFromEuler(t){this.quaternion.setFromEuler(t,!0)}setRotationFromMatrix(t){this.quaternion.setFromRotationMatrix(t)}setRotationFromQuaternion(t){this.quaternion.copy(t)}rotateOnAxis(t,e){return Xs.setFromAxisAngle(t,e),this.quaternion.multiply(Xs),this}rotateOnWorldAxis(t,e){return Xs.setFromAxisAngle(t,e),this.quaternion.premultiply(Xs),this}rotateX(t){return this.rotateOnAxis(nf,t)}rotateY(t){return this.rotateOnAxis(sf,t)}rotateZ(t){return this.rotateOnAxis(rf,t)}translateOnAxis(t,e){return ef.copy(t).applyQuaternion(this.quaternion),this.position.add(ef.multiplyScalar(e)),this}translateX(t){return this.translateOnAxis(nf,t)}translateY(t){return this.translateOnAxis(sf,t)}translateZ(t){return this.translateOnAxis(rf,t)}localToWorld(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(this.matrixWorld)}worldToLocal(t){return this.updateWorldMatrix(!0,!1),t.applyMatrix4(gi.copy(this.matrixWorld).invert())}lookAt(t,e,i){t.isVector3?la.copy(t):la.set(t,e,i);let s=this.parent;this.updateWorldMatrix(!0,!1),Nr.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?gi.lookAt(Nr,la,this.up):gi.lookAt(la,Nr,this.up),this.quaternion.setFromRotationMatrix(gi),s&&(gi.extractRotation(s.matrixWorld),Xs.setFromRotationMatrix(gi),this.quaternion.premultiply(Xs.invert()))}add(t){if(arguments.length>1){for(let e=0;e<arguments.length;e++)this.add(arguments[e]);return this}return t===this?(le("Object3D.add: object can't be added as a child of itself.",t),this):(t&&t.isObject3D?(t.removeFromParent(),t.parent=this,this.children.push(t),t.dispatchEvent(of),qs.child=t,this.dispatchEvent(qs),qs.child=null):le("Object3D.add: object not an instance of THREE.Object3D.",t),this)}remove(t){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let e=this.children.indexOf(t);return e!==-1&&(t.parent=null,this.children.splice(e,1),t.dispatchEvent(pm),Xc.child=t,this.dispatchEvent(Xc),Xc.child=null),this}removeFromParent(){let t=this.parent;return t!==null&&t.remove(this),this}clear(){return this.remove(...this.children)}attach(t){return this.updateWorldMatrix(!0,!1),gi.copy(this.matrixWorld).invert(),t.parent!==null&&(t.parent.updateWorldMatrix(!0,!1),gi.multiply(t.parent.matrixWorld)),t.applyMatrix4(gi),t.removeFromParent(),t.parent=this,this.children.push(t),t.updateWorldMatrix(!1,!0),t.dispatchEvent(of),qs.child=t,this.dispatchEvent(qs),qs.child=null,this}getObjectById(t){return this.getObjectByProperty("id",t)}getObjectByName(t){return this.getObjectByProperty("name",t)}getObjectByProperty(t,e){if(this[t]===e)return this;for(let i=0,s=this.children.length;i<s;i++){let o=this.children[i].getObjectByProperty(t,e);if(o!==void 0)return o}}getObjectsByProperty(t,e,i=[]){this[t]===e&&i.push(this);let s=this.children;for(let r=0,o=s.length;r<o;r++)s[r].getObjectsByProperty(t,e,i);return i}getWorldPosition(t){return this.updateWorldMatrix(!0,!1),t.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Nr,t,fm),t}getWorldScale(t){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Nr,dm,t),t}getWorldDirection(t){this.updateWorldMatrix(!0,!1);let e=this.matrixWorld.elements;return t.set(e[8],e[9],e[10]).normalize()}raycast(){}intersectsFrustum(){return!0}traverse(t){t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverse(t)}traverseVisible(t){if(this.visible===!1)return;t(this);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].traverseVisible(t)}traverseAncestors(t){let e=this.parent;e!==null&&(t(e),e.traverseAncestors(t))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale);let t=this.pivot;if(t!==null){let e=t.x,i=t.y,s=t.z,r=this.matrix.elements;r[12]+=e-r[0]*e-r[4]*i-r[8]*s,r[13]+=i-r[1]*e-r[5]*i-r[9]*s,r[14]+=s-r[2]*e-r[6]*i-r[10]*s}this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(t){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||t)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,t=!0);let e=this.children;for(let i=0,s=e.length;i<s;i++)e[i].updateMatrixWorld(t)}updateWorldMatrix(t,e,i=!1){let s=this.parent;if(t===!0&&s!==null&&s.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||i)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,i=!0),e===!0){let r=this.children;for(let o=0,a=r.length;o<a;o++)r[o].updateWorldMatrix(!1,!0,i)}}toJSON(t){let e=t===void 0||typeof t=="string",i={};e&&(t={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.7,type:"Object",generator:"Object3D.toJSON"});let s={};s.uuid=this.uuid,s.type=this.type,s.name=this.name,s.castShadow=this.castShadow,s.receiveShadow=this.receiveShadow,s.visible=this.visible,s.frustumCulled=this.frustumCulled,s.renderOrder=this.renderOrder,s.static=this.static,s.matrixAutoUpdate=this.matrixAutoUpdate,Object.keys(this.userData).length>0&&(s.userData=this.userData),s.layers=this.layers.mask,s.matrix=this.matrix.toArray(),s.up=this.up.toArray(),this.pivot!==null&&(s.pivot=this.pivot.toArray()),this.morphTargetDictionary!==void 0&&(s.morphTargetDictionary=Object.assign({},this.morphTargetDictionary)),this.morphTargetInfluences!==void 0&&(s.morphTargetInfluences=this.morphTargetInfluences.slice()),this.isInstancedMesh&&(s.type="InstancedMesh",s.count=this.count,s.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(s.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(s.type="BatchedMesh",s.perObjectFrustumCulled=this.perObjectFrustumCulled,s.sortObjects=this.sortObjects,s.drawRanges=this._drawRanges,s.reservedRanges=this._reservedRanges,s.geometryInfo=this._geometryInfo.map(a=>({...a,boundingBox:a.boundingBox?a.boundingBox.toJSON():void 0,boundingSphere:a.boundingSphere?a.boundingSphere.toJSON():void 0})),s.instanceInfo=this._instanceInfo.map(a=>({...a})),s.availableInstanceIds=this._availableInstanceIds.slice(),s.availableGeometryIds=this._availableGeometryIds.slice(),s.nextIndexStart=this._nextIndexStart,s.nextVertexStart=this._nextVertexStart,s.geometryCount=this._geometryCount,s.maxInstanceCount=this._maxInstanceCount,s.maxVertexCount=this._maxVertexCount,s.maxIndexCount=this._maxIndexCount,s.geometryInitialized=this._geometryInitialized,s.matricesTexture=this._matricesTexture.toJSON(t),s.indirectTexture=this._indirectTexture.toJSON(t),this._colorsTexture!==null&&(s.colorsTexture=this._colorsTexture.toJSON(t)),this.boundingSphere!==null&&(s.boundingSphere=this.boundingSphere.toJSON()),this.boundingBox!==null&&(s.boundingBox=this.boundingBox.toJSON()));function r(a,l){return a[l.uuid]===void 0&&(a[l.uuid]=l.toJSON(t)),l.uuid}if(this.isScene)this.background&&(this.background.isColor?s.background=this.background.toJSON():this.background.isTexture&&(s.background=this.background.toJSON(t).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(s.environment=this.environment.toJSON(t).uuid);else if(this.isMesh||this.isLine||this.isPoints){s.geometry=r(t.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let l=a.shapes;if(Array.isArray(l))for(let c=0,h=l.length;c<h;c++){let d=l[c];r(t.shapes,d)}else r(t.shapes,l)}}if(this.isSkinnedMesh&&(s.bindMode=this.bindMode,s.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(r(t.skeletons,this.skeleton),s.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let l=0,c=this.material.length;l<c;l++)a.push(r(t.materials,this.material[l]));s.material=a}else s.material=r(t.materials,this.material);if(this.children.length>0){s.children=[];for(let a=0;a<this.children.length;a++)s.children.push(this.children[a].toJSON(t).object)}if(this.animations.length>0){s.animations=[];for(let a=0;a<this.animations.length;a++){let l=this.animations[a];s.animations.push(r(t.animations,l))}}if(e){let a=o(t.geometries),l=o(t.materials),c=o(t.textures),h=o(t.images),d=o(t.shapes),u=o(t.skeletons),f=o(t.animations),_=o(t.nodes);a.length>0&&(i.geometries=a),l.length>0&&(i.materials=l),c.length>0&&(i.textures=c),h.length>0&&(i.images=h),d.length>0&&(i.shapes=d),u.length>0&&(i.skeletons=u),f.length>0&&(i.animations=f),_.length>0&&(i.nodes=_)}return i.object=s,i;function o(a){let l=[];for(let c in a){let h=a[c];delete h.metadata,l.push(h)}return l}}clone(t){return new this.constructor().copy(this,t)}copy(t,e=!0){if(this.name=t.name,this.up.copy(t.up),this.position.copy(t.position),this.rotation.order=t.rotation.order,this.quaternion.copy(t.quaternion),this.scale.copy(t.scale),this.pivot=t.pivot!==null?t.pivot.clone():null,this.matrix.copy(t.matrix),this.matrixWorld.copy(t.matrixWorld),this.matrixAutoUpdate=t.matrixAutoUpdate,this.matrixWorldAutoUpdate=t.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=t.matrixWorldNeedsUpdate,this.layers.mask=t.layers.mask,this.visible=t.visible,this.castShadow=t.castShadow,this.receiveShadow=t.receiveShadow,this.frustumCulled=t.frustumCulled,this.renderOrder=t.renderOrder,this.static=t.static,this.animations=t.animations.slice(),this.userData=JSON.parse(JSON.stringify(t.userData)),e===!0)for(let i=0;i<t.children.length;i++){let s=t.children[i];this.add(s.clone())}return this}dispose(){this.dispatchEvent({type:"dispose"})}};Qe.DEFAULT_UP=new Y(0,1,0);Qe.DEFAULT_MATRIX_AUTO_UPDATE=!0;Qe.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var Mi=class extends Qe{constructor(){super(),this.isGroup=!0,this.type="Group"}},mm={type:"move"},cr=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new Mi,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new Mi,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new Y,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new Y),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new Mi,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new Y,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new Y,this._grip.eventsEnabled=!1),this._grip}dispatchEvent(t){return this._targetRay!==null&&this._targetRay.dispatchEvent(t),this._grip!==null&&this._grip.dispatchEvent(t),this._hand!==null&&this._hand.dispatchEvent(t),this}connect(t){if(t&&t.hand){let e=this._hand;if(e)for(let i of t.hand.values())this._getHandJoint(e,i)}return this.dispatchEvent({type:"connected",data:t}),this}disconnect(t){return this.dispatchEvent({type:"disconnected",data:t}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(t,e,i){let s=null,r=null,o=null,a=this._targetRay,l=this._grip,c=this._hand;if(t&&e.session.visibilityState!=="visible-blurred"){if(c&&t.hand){o=!0;for(let b of t.hand.values()){let m=e.getJointPose(b,i),g=this._getHandJoint(c,b);m!==null&&(g.matrix.fromArray(m.transform.matrix),g.matrix.decompose(g.position,g.quaternion,g.scale),g.matrixWorldNeedsUpdate=!0,g.jointRadius=m.radius),g.visible=m!==null}let h=c.joints["index-finger-tip"],d=c.joints["thumb-tip"],u=h.position.distanceTo(d.position),f=.02,_=.005;c.inputState.pinching&&u>f+_?(c.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:t.handedness,target:this})):!c.inputState.pinching&&u<=f-_&&(c.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:t.handedness,target:this}))}else l!==null&&t.gripSpace&&(r=e.getPose(t.gripSpace,i),r!==null&&(l.matrix.fromArray(r.transform.matrix),l.matrix.decompose(l.position,l.quaternion,l.scale),l.matrixWorldNeedsUpdate=!0,r.linearVelocity?(l.hasLinearVelocity=!0,l.linearVelocity.copy(r.linearVelocity)):l.hasLinearVelocity=!1,r.angularVelocity?(l.hasAngularVelocity=!0,l.angularVelocity.copy(r.angularVelocity)):l.hasAngularVelocity=!1,l.eventsEnabled&&l.dispatchEvent({type:"gripUpdated",data:t,target:this})));a!==null&&(s=e.getPose(t.targetRaySpace,i),s===null&&r!==null&&(s=r),s!==null&&(a.matrix.fromArray(s.transform.matrix),a.matrix.decompose(a.position,a.quaternion,a.scale),a.matrixWorldNeedsUpdate=!0,s.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(s.linearVelocity)):a.hasLinearVelocity=!1,s.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(s.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(mm)))}return a!==null&&(a.visible=s!==null),l!==null&&(l.visible=r!==null),c!==null&&(c.visible=o!==null),this}_getHandJoint(t,e){if(t.joints[e.jointName]===void 0){let i=new Mi;i.matrixAutoUpdate=!1,i.visible=!1,t.joints[e.jointName]=i,t.add(i)}return t.joints[e.jointName]}},dd={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},Gi={h:0,s:0,l:0},ca={h:0,s:0,l:0};function qc(n,t,e){return e<0&&(e+=1),e>1&&(e-=1),e<1/6?n+(t-n)*6*e:e<1/2?t:e<2/3?n+(t-n)*6*(2/3-e):n}var ge=class{constructor(t,e,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(t,e,i)}set(t,e,i){if(e===void 0&&i===void 0){let s=t;s&&s.isColor?this.copy(s):typeof s=="number"?this.setHex(s):typeof s=="string"&&this.setStyle(s)}else this.setRGB(t,e,i);return this}setScalar(t){return this.r=t,this.g=t,this.b=t,this}setHex(t,e=gn){return t=Math.floor(t),this.r=(t>>16&255)/255,this.g=(t>>8&255)/255,this.b=(t&255)/255,be.colorSpaceToWorking(this,e),this}setRGB(t,e,i,s=be.workingColorSpace){return this.r=t,this.g=e,this.b=i,be.colorSpaceToWorking(this,s),this}setHSL(t,e,i,s=be.workingColorSpace){if(t=im(t,1),e=Me(e,0,1),i=Me(i,0,1),e===0)this.r=this.g=this.b=i;else{let r=i<=.5?i*(1+e):i+e-i*e,o=2*i-r;this.r=qc(o,r,t+1/3),this.g=qc(o,r,t),this.b=qc(o,r,t-1/3)}return be.colorSpaceToWorking(this,s),this}setStyle(t,e=gn){function i(r){r!==void 0&&parseFloat(r)<1&&oe("Color: Alpha component of "+t+" will be ignored.")}let s;if(s=/^(\w+)\(([^\)]*)\)/.exec(t)){let r,o=s[1],a=s[2];switch(o){case"rgb":case"rgba":if(r=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(255,parseInt(r[1],10))/255,Math.min(255,parseInt(r[2],10))/255,Math.min(255,parseInt(r[3],10))/255,e);if(r=/^\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setRGB(Math.min(100,parseFloat(r[1]))/100,Math.min(100,parseFloat(r[2]))/100,Math.min(100,parseFloat(r[3]))/100,e);break;case"hsl":case"hsla":if(r=/^\s*([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*,\s*(\d+(?:\.\d+)?|\.\d+)\%\s*(?:,\s*(\d+(?:\.\d+)?|\.\d+)\s*)?$/.exec(a))return i(r[4]),this.setHSL(parseFloat(r[1])/360,parseFloat(r[2])/100,parseFloat(r[3])/100,e);break;default:oe("Color: Unknown color model "+t)}}else if(s=/^\#([A-Fa-f\d]+)$/.exec(t)){let r=s[1],o=r.length;if(o===3)return this.setRGB(parseInt(r.charAt(0),16)/15,parseInt(r.charAt(1),16)/15,parseInt(r.charAt(2),16)/15,e);if(o===6)return this.setHex(parseInt(r,16),e);oe("Color: Invalid hex color "+t)}else if(t&&t.length>0)return this.setColorName(t,e);return this}setColorName(t,e=gn){let i=dd[t.toLowerCase()];return i!==void 0?this.setHex(i,e):oe("Color: Unknown color "+t),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(t){return this.r=t.r,this.g=t.g,this.b=t.b,this}copySRGBToLinear(t){return this.r=Si(t.r),this.g=Si(t.g),this.b=Si(t.b),this}copyLinearToSRGB(t){return this.r=ir(t.r),this.g=ir(t.g),this.b=ir(t.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(t=gn){return be.workingToColorSpace(fn.copy(this),t),Math.round(Me(fn.r*255,0,255))*65536+Math.round(Me(fn.g*255,0,255))*256+Math.round(Me(fn.b*255,0,255))}getHexString(t=gn){return("000000"+this.getHex(t).toString(16)).slice(-6)}getHSL(t,e=be.workingColorSpace){be.workingToColorSpace(fn.copy(this),e);let i=fn.r,s=fn.g,r=fn.b,o=Math.max(i,s,r),a=Math.min(i,s,r),l,c,h=(a+o)/2;if(a===o)l=0,c=0;else{let d=o-a;switch(c=h<=.5?d/(o+a):d/(2-o-a),o){case i:l=(s-r)/d+(s<r?6:0);break;case s:l=(r-i)/d+2;break;case r:l=(i-s)/d+4;break}l/=6}return t.h=l,t.s=c,t.l=h,t}getRGB(t,e=be.workingColorSpace){return be.workingToColorSpace(fn.copy(this),e),t.r=fn.r,t.g=fn.g,t.b=fn.b,t}getStyle(t=gn){be.workingToColorSpace(fn.copy(this),t);let e=fn.r,i=fn.g,s=fn.b;return t!==gn?`color(${t} ${e.toFixed(3)} ${i.toFixed(3)} ${s.toFixed(3)})`:`rgb(${Math.round(e*255)},${Math.round(i*255)},${Math.round(s*255)})`}offsetHSL(t,e,i){return this.getHSL(Gi),this.setHSL(Gi.h+t,Gi.s+e,Gi.l+i)}add(t){return this.r+=t.r,this.g+=t.g,this.b+=t.b,this}addColors(t,e){return this.r=t.r+e.r,this.g=t.g+e.g,this.b=t.b+e.b,this}addScalar(t){return this.r+=t,this.g+=t,this.b+=t,this}sub(t){return this.r=Math.max(0,this.r-t.r),this.g=Math.max(0,this.g-t.g),this.b=Math.max(0,this.b-t.b),this}multiply(t){return this.r*=t.r,this.g*=t.g,this.b*=t.b,this}multiplyScalar(t){return this.r*=t,this.g*=t,this.b*=t,this}lerp(t,e){return this.r+=(t.r-this.r)*e,this.g+=(t.g-this.g)*e,this.b+=(t.b-this.b)*e,this}lerpColors(t,e,i){return this.r=t.r+(e.r-t.r)*i,this.g=t.g+(e.g-t.g)*i,this.b=t.b+(e.b-t.b)*i,this}lerpHSL(t,e){this.getHSL(Gi),t.getHSL(ca);let i=zc(Gi.h,ca.h,e),s=zc(Gi.s,ca.s,e),r=zc(Gi.l,ca.l,e);return this.setHSL(i,s,r),this}setFromVector3(t){return this.r=t.x,this.g=t.y,this.b=t.z,this}applyMatrix3(t){let e=this.r,i=this.g,s=this.b,r=t.elements;return this.r=r[0]*e+r[3]*i+r[6]*s,this.g=r[1]*e+r[4]*i+r[7]*s,this.b=r[2]*e+r[5]*i+r[8]*s,this}equals(t){return t.r===this.r&&t.g===this.g&&t.b===this.b}fromArray(t,e=0){return this.r=t[e],this.g=t[e+1],this.b=t[e+2],this}toArray(t=[],e=0){return t[e]=this.r,t[e+1]=this.g,t[e+2]=this.b,t}fromBufferAttribute(t,e){return this.r=t.getX(e),this.g=t.getY(e),this.b=t.getZ(e),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},fn=new ge;ge.NAMES=dd;var Yi=class extends Qe{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new kn,this.environmentIntensity=1,this.environmentRotation=new kn,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(t,e){return super.copy(t,e),this.background=t.background!==null?t.background.clone():null,this.environment=t.environment!==null?t.environment.clone():null,this.fog=t.fog!==null?t.fog.clone():null,this.backgroundBlurriness=t.backgroundBlurriness,this.backgroundIntensity=t.backgroundIntensity,this.backgroundRotation.copy(t.backgroundRotation),this.environmentIntensity=t.environmentIntensity,this.environmentRotation.copy(t.environmentRotation),this.overrideMaterial=t.overrideMaterial!==null?t.overrideMaterial.clone():null,this.matrixAutoUpdate=t.matrixAutoUpdate,this}toJSON(t){let e=super.toJSON(t);return this.fog!==null&&(e.object.fog=this.fog.toJSON()),e.object.backgroundBlurriness=this.backgroundBlurriness,e.object.backgroundIntensity=this.backgroundIntensity,e.object.backgroundRotation=this.backgroundRotation.toArray(),e.object.environmentIntensity=this.environmentIntensity,e.object.environmentRotation=this.environmentRotation.toArray(),e}},Wn=new Y,_i=new Y,Yc=new Y,xi=new Y,Ys=new Y,$s=new Y,af=new Y,$c=new Y,Zc=new Y,Jc=new Y,Kc=new Ge,Qc=new Ge,jc=new Ge,qi=class n{constructor(t=new Y,e=new Y,i=new Y){this.a=t,this.b=e,this.c=i}static getNormal(t,e,i,s){s.subVectors(i,e),Wn.subVectors(t,e),s.cross(Wn);let r=s.lengthSq();return r>0?s.multiplyScalar(1/Math.sqrt(r)):s.set(0,0,0)}static getBarycoord(t,e,i,s,r){Wn.subVectors(s,e),_i.subVectors(i,e),Yc.subVectors(t,e);let o=Wn.dot(Wn),a=Wn.dot(_i),l=Wn.dot(Yc),c=_i.dot(_i),h=_i.dot(Yc),d=o*c-a*a;if(d===0)return r.set(0,0,0),null;let u=1/d,f=(c*l-a*h)*u,_=(o*h-a*l)*u;return r.set(1-f-_,_,f)}static containsPoint(t,e,i,s){return this.getBarycoord(t,e,i,s,xi)===null?!1:xi.x>=0&&xi.y>=0&&xi.x+xi.y<=1}static getInterpolation(t,e,i,s,r,o,a,l){return this.getBarycoord(t,e,i,s,xi)===null?(l.x=0,l.y=0,"z"in l&&(l.z=0),"w"in l&&(l.w=0),null):(l.setScalar(0),l.addScaledVector(r,xi.x),l.addScaledVector(o,xi.y),l.addScaledVector(a,xi.z),l)}static getInterpolatedAttribute(t,e,i,s,r,o){return Kc.setScalar(0),Qc.setScalar(0),jc.setScalar(0),Kc.fromBufferAttribute(t,e),Qc.fromBufferAttribute(t,i),jc.fromBufferAttribute(t,s),o.setScalar(0),o.addScaledVector(Kc,r.x),o.addScaledVector(Qc,r.y),o.addScaledVector(jc,r.z),o}static isFrontFacing(t,e,i,s){return Wn.subVectors(i,e),_i.subVectors(t,e),Wn.cross(_i).dot(s)<0}set(t,e,i){return this.a.copy(t),this.b.copy(e),this.c.copy(i),this}setFromPointsAndIndices(t,e,i,s){return this.a.copy(t[e]),this.b.copy(t[i]),this.c.copy(t[s]),this}setFromAttributeAndIndices(t,e,i,s){return this.a.fromBufferAttribute(t,e),this.b.fromBufferAttribute(t,i),this.c.fromBufferAttribute(t,s),this}clone(){return new this.constructor().copy(this)}copy(t){return this.a.copy(t.a),this.b.copy(t.b),this.c.copy(t.c),this}getArea(){return Wn.subVectors(this.c,this.b),_i.subVectors(this.a,this.b),Wn.cross(_i).length()*.5}getMidpoint(t){return t.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(t){return n.getNormal(this.a,this.b,this.c,t)}getPlane(t){return t.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(t,e){return n.getBarycoord(t,this.a,this.b,this.c,e)}getInterpolation(t,e,i,s,r){return n.getInterpolation(t,this.a,this.b,this.c,e,i,s,r)}containsPoint(t){return n.containsPoint(t,this.a,this.b,this.c)}isFrontFacing(t){return n.isFrontFacing(this.a,this.b,this.c,t)}intersectsBox(t){return t.intersectsTriangle(this)}closestPointToPoint(t,e){let i=this.a,s=this.b,r=this.c,o,a;Ys.subVectors(s,i),$s.subVectors(r,i),$c.subVectors(t,i);let l=Ys.dot($c),c=$s.dot($c);if(l<=0&&c<=0)return e.copy(i);Zc.subVectors(t,s);let h=Ys.dot(Zc),d=$s.dot(Zc);if(h>=0&&d<=h)return e.copy(s);let u=l*d-h*c;if(u<=0&&l>=0&&h<=0&&l-h>0)return o=l/(l-h),e.copy(i).addScaledVector(Ys,o);Jc.subVectors(t,r);let f=Ys.dot(Jc),_=$s.dot(Jc);if(_>=0&&f<=_)return e.copy(r);let b=f*c-l*_;if(b<=0&&c>=0&&_<=0)return a=c/(c-_),e.copy(i).addScaledVector($s,a);let m=h*_-f*d;if(m<=0&&d-h>=0&&f-_>=0)return af.subVectors(r,s),a=(d-h)/(d-h+(f-_)),e.copy(s).addScaledVector(af,a);let g=1/(m+b+u);return o=b*g,a=u*g,e.copy(i).addScaledVector(Ys,o).addScaledVector($s,a)}equals(t){return t.a.equals(this.a)&&t.b.equals(this.b)&&t.c.equals(this.c)}},ri=class{constructor(t=new Y(1/0,1/0,1/0),e=new Y(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=t,this.max=e}set(t,e){return this.min.copy(t),this.max.copy(e),this}setFromArray(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e+=3)this.expandByPoint(Xn.fromArray(t,e));return this}setFromBufferAttribute(t){this.makeEmpty();for(let e=0,i=t.count;e<i;e++)this.expandByPoint(Xn.fromBufferAttribute(t,e));return this}setFromPoints(t){this.makeEmpty();for(let e=0,i=t.length;e<i;e++)this.expandByPoint(t[e]);return this}setFromCenterAndSize(t,e){let i=Xn.copy(e).multiplyScalar(.5);return this.min.copy(t).sub(i),this.max.copy(t).add(i),this}setFromObject(t,e=!1){return this.makeEmpty(),this.expandByObject(t,e)}clone(){return new this.constructor().copy(this)}copy(t){return this.min.copy(t.min),this.max.copy(t.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(t){return this.isEmpty()?t.set(0,0,0):t.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(t){return this.isEmpty()?t.set(0,0,0):t.subVectors(this.max,this.min)}expandByPoint(t){return this.min.min(t),this.max.max(t),this}expandByVector(t){return this.min.sub(t),this.max.add(t),this}expandByScalar(t){return this.min.addScalar(-t),this.max.addScalar(t),this}expandByObject(t,e=!1){t.updateWorldMatrix(!1,!1);let i=t.geometry;if(i!==void 0){let r=i.getAttribute("position");if(e===!0&&r!==void 0&&t.isInstancedMesh!==!0&&t.isBatchedMesh!==!0)for(let o=0,a=r.count;o<a;o++)t.isMesh===!0?t.getVertexPosition(o,Xn):Xn.fromBufferAttribute(r,o),Xn.applyMatrix4(t.matrixWorld),this.expandByPoint(Xn);else t.boundingBox!==void 0?(t.boundingBox===null&&t.computeBoundingBox(),ha.copy(t.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),ha.copy(i.boundingBox)),ha.applyMatrix4(t.matrixWorld),this.union(ha)}let s=t.children;for(let r=0,o=s.length;r<o;r++)this.expandByObject(s[r],e);return this}containsPoint(t){return t.x>=this.min.x&&t.x<=this.max.x&&t.y>=this.min.y&&t.y<=this.max.y&&t.z>=this.min.z&&t.z<=this.max.z}containsBox(t){return this.min.x<=t.min.x&&t.max.x<=this.max.x&&this.min.y<=t.min.y&&t.max.y<=this.max.y&&this.min.z<=t.min.z&&t.max.z<=this.max.z}getParameter(t,e){return e.set((t.x-this.min.x)/(this.max.x-this.min.x),(t.y-this.min.y)/(this.max.y-this.min.y),(t.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(t){return t.max.x>=this.min.x&&t.min.x<=this.max.x&&t.max.y>=this.min.y&&t.min.y<=this.max.y&&t.max.z>=this.min.z&&t.min.z<=this.max.z}intersectsSphere(t){return this.clampPoint(t.center,Xn),Xn.distanceToSquared(t.center)<=t.radius*t.radius}intersectsPlane(t){let e,i;return t.normal.x>0?(e=t.normal.x*this.min.x,i=t.normal.x*this.max.x):(e=t.normal.x*this.max.x,i=t.normal.x*this.min.x),t.normal.y>0?(e+=t.normal.y*this.min.y,i+=t.normal.y*this.max.y):(e+=t.normal.y*this.max.y,i+=t.normal.y*this.min.y),t.normal.z>0?(e+=t.normal.z*this.min.z,i+=t.normal.z*this.max.z):(e+=t.normal.z*this.max.z,i+=t.normal.z*this.min.z),e<=-t.constant&&i>=-t.constant}intersectsTriangle(t){if(this.isEmpty())return!1;this.getCenter(Ur),ua.subVectors(this.max,Ur),Zs.subVectors(t.a,Ur),Js.subVectors(t.b,Ur),Ks.subVectors(t.c,Ur),Vi.subVectors(Js,Zs),Wi.subVectors(Ks,Js),ds.subVectors(Zs,Ks);let e=[0,-Vi.z,Vi.y,0,-Wi.z,Wi.y,0,-ds.z,ds.y,Vi.z,0,-Vi.x,Wi.z,0,-Wi.x,ds.z,0,-ds.x,-Vi.y,Vi.x,0,-Wi.y,Wi.x,0,-ds.y,ds.x,0];return!th(e,Zs,Js,Ks,ua)||(e=[1,0,0,0,1,0,0,0,1],!th(e,Zs,Js,Ks,ua))?!1:(fa.crossVectors(Vi,Wi),e=[fa.x,fa.y,fa.z],th(e,Zs,Js,Ks,ua))}clampPoint(t,e){return e.copy(t).clamp(this.min,this.max)}distanceToPoint(t){return this.clampPoint(t,Xn).distanceTo(t)}getBoundingSphere(t){return this.isEmpty()?t.makeEmpty():(this.getCenter(t.center),t.radius=this.getSize(Xn).length()*.5),t}intersect(t){return this.min.max(t.min),this.max.min(t.max),this.isEmpty()&&this.makeEmpty(),this}union(t){return this.min.min(t.min),this.max.max(t.max),this}applyMatrix4(t){return this.isEmpty()?this:(yi[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(t),yi[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(t),yi[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(t),yi[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(t),yi[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(t),yi[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(t),yi[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(t),yi[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(t),this.setFromPoints(yi),this)}translate(t){return this.min.add(t),this.max.add(t),this}equals(t){return t.min.equals(this.min)&&t.max.equals(this.max)}toJSON(){return{min:this.min.toArray(),max:this.max.toArray()}}fromJSON(t){return this.min.fromArray(t.min),this.max.fromArray(t.max),this}},yi=[new Y,new Y,new Y,new Y,new Y,new Y,new Y,new Y],Xn=new Y,ha=new ri,Zs=new Y,Js=new Y,Ks=new Y,Vi=new Y,Wi=new Y,ds=new Y,Ur=new Y,ua=new Y,fa=new Y,ps=new Y;function th(n,t,e,i,s){for(let r=0,o=n.length-3;r<=o;r+=3){ps.fromArray(n,r);let a=s.x*Math.abs(ps.x)+s.y*Math.abs(ps.y)+s.z*Math.abs(ps.z),l=t.dot(ps),c=e.dot(ps),h=i.dot(ps);if(Math.max(-Math.max(l,c,h),Math.min(l,c,h))>a)return!1}return!0}var Ze=new Y,da=new wt,gm=0,qn=class extends si{constructor(t,e,i=!1){if(super(),Array.isArray(t))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,Object.defineProperty(this,"id",{value:gm++}),this.name="",this.array=t,this.itemSize=e,this.count=t!==void 0?t.length/e:0,this.normalized=i,this.usage=ad,this.updateRanges=[],this.gpuType=Hn,this.version=0,this._normalizationScale=t!==void 0?Yh(t):void 0}onUploadCallback(){}set needsUpdate(t){t===!0&&this.version++}setUsage(t){return this.usage=t,this}addUpdateRange(t,e){this.updateRanges.push({start:t,count:e})}clearUpdateRanges(){this.updateRanges.length=0}copy(t){return this.name=t.name,this.array=new t.array.constructor(t.array),this.itemSize=t.itemSize,this.count=t.count,this.normalized=t.normalized,this.usage=t.usage,this.gpuType=t.gpuType,this._normalizationScale=t._normalizationScale,this}copyAt(t,e,i){t*=this.itemSize,i*=e.itemSize;for(let s=0,r=this.itemSize;s<r;s++)this.array[t+s]=e.array[i+s];return this}copyArray(t){return this.array.set(t),this}applyMatrix3(t){if(this.itemSize===2)for(let e=0,i=this.count;e<i;e++)da.fromBufferAttribute(this,e),da.applyMatrix3(t),this.setXY(e,da.x,da.y);else if(this.itemSize===3)for(let e=0,i=this.count;e<i;e++)Ze.fromBufferAttribute(this,e),Ze.applyMatrix3(t),this.setXYZ(e,Ze.x,Ze.y,Ze.z);return this}applyMatrix4(t){for(let e=0,i=this.count;e<i;e++)Ze.fromBufferAttribute(this,e),Ze.applyMatrix4(t),this.setXYZ(e,Ze.x,Ze.y,Ze.z);return this}applyNormalMatrix(t){for(let e=0,i=this.count;e<i;e++)Ze.fromBufferAttribute(this,e),Ze.applyNormalMatrix(t),this.setXYZ(e,Ze.x,Ze.y,Ze.z);return this}transformDirection(t){for(let e=0,i=this.count;e<i;e++)Ze.fromBufferAttribute(this,e),Ze.transformDirection(t),this.setXYZ(e,Ze.x,Ze.y,Ze.z);return this}set(t,e=0){return this.array.set(t,e),this}getComponent(t,e){let i=this.array[t*this.itemSize+e];return this.normalized&&(i=this._denormalize(i)),i}setComponent(t,e,i){return this.normalized&&(i=this._normalize(i)),this.array[t*this.itemSize+e]=i,this}getX(t){let e=this.array[t*this.itemSize];return this.normalized&&(e=this._denormalize(e)),e}setX(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize]=e,this}getY(t){let e=this.array[t*this.itemSize+1];return this.normalized&&(e=this._denormalize(e)),e}setY(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+1]=e,this}getZ(t){let e=this.array[t*this.itemSize+2];return this.normalized&&(e=this._denormalize(e)),e}setZ(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+2]=e,this}getW(t){let e=this.array[t*this.itemSize+3];return this.normalized&&(e=this._denormalize(e)),e}setW(t,e){return this.normalized&&(e=this._normalize(e)),this.array[t*this.itemSize+3]=e,this}setXY(t,e,i){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i)),this.array[t+0]=e,this.array[t+1]=i,this}setXYZ(t,e,i,s){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this}setXYZW(t,e,i,s,r){return t*=this.itemSize,this.normalized&&(e=this._normalize(e),i=this._normalize(i),s=this._normalize(s),r=this._normalize(r)),this.array[t+0]=e,this.array[t+1]=i,this.array[t+2]=s,this.array[t+3]=r,this}onUpload(t){return this.onUploadCallback=t,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let t={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return t.name=this.name,t.usage=this.usage,t.gpuType=this.gpuType,t}dispose(){this.dispatchEvent({type:"dispose"})}_denormalize(t){let e=this._normalizationScale;return e!==void 0?Math.max(t/e,-1):sm(t,this.array)}_normalize(t){let e=this._normalizationScale;return e!==void 0?Math.round(t*e):rm(t,this.array)}};var $r=class extends qn{constructor(t,e,i){super(new Uint16Array(t),e,i)}};var Zr=class extends qn{constructor(t,e,i){super(new Uint32Array(t),e,i)}};var we=class extends qn{constructor(t,e,i){super(new Float32Array(t),e,i)}},_m=new ri,Fr=new Y,eh=new Y,$i=class{constructor(t=new Y,e=-1){this.isSphere=!0,this.center=t,this.radius=e}set(t,e){return this.center.copy(t),this.radius=e,this}setFromPoints(t,e){let i=this.center;e!==void 0?i.copy(e):_m.setFromPoints(t).getCenter(i);let s=0;for(let r=0,o=t.length;r<o;r++)s=Math.max(s,i.distanceToSquared(t[r]));return this.radius=Math.sqrt(s),this}copy(t){return this.center.copy(t.center),this.radius=t.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(t){return t.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(t){return t.distanceTo(this.center)-this.radius}intersectsSphere(t){let e=this.radius+t.radius;return t.center.distanceToSquared(this.center)<=e*e}intersectsBox(t){return t.intersectsSphere(this)}intersectsPlane(t){return Math.abs(t.distanceToPoint(this.center))<=this.radius}clampPoint(t,e){let i=this.center.distanceToSquared(t);return e.copy(t),i>this.radius*this.radius&&(e.sub(this.center).normalize(),e.multiplyScalar(this.radius).add(this.center)),e}getBoundingBox(t){return this.isEmpty()?(t.makeEmpty(),t):(t.set(this.center,this.center),t.expandByScalar(this.radius),t)}applyMatrix4(t){return this.center.applyMatrix4(t),this.radius=this.radius*t.getMaxScaleOnAxis(),this}translate(t){return this.center.add(t),this}expandByPoint(t){if(this.isEmpty())return this.center.copy(t),this.radius=0,this;Fr.subVectors(t,this.center);let e=Fr.lengthSq();if(e>this.radius*this.radius){let i=Math.sqrt(e),s=(i-this.radius)*.5;this.center.addScaledVector(Fr,s/i),this.radius+=s}return this}union(t){return t.isEmpty()?this:this.isEmpty()?(this.copy(t),this):(this.center.equals(t.center)===!0?this.radius=Math.max(this.radius,t.radius):(eh.subVectors(t.center,this.center).setLength(t.radius),this.expandByPoint(Fr.copy(t.center).add(eh)),this.expandByPoint(Fr.copy(t.center).sub(eh))),this)}equals(t){return t.center.equals(this.center)&&t.radius===this.radius}clone(){return new this.constructor().copy(this)}toJSON(){return{radius:this.radius,center:this.center.toArray()}}fromJSON(t){return this.radius=t.radius,this.center.fromArray(t.center),this}},xm=0,On=new Ue,nh=new Qe,Qs=new Y,Tn=new ri,Or=new ri,sn=new Y,an=class n extends si{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:xm++}),this.uuid=_r(),this.name="",this.type="BufferGeometry",this.index=null,this.indirect=null,this.indirectOffset=0,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={},this._transformed=!1}getIndex(){return this.index}setIndex(t){return Array.isArray(t)?this.index=new(em(t)?Zr:$r)(t,1):this.index=t,this}setIndirect(t,e=0){return this.indirect=t,this.indirectOffset=e,this}getIndirect(){return this.indirect}getAttribute(t){return this.attributes[t]}setAttribute(t,e){return this.attributes[t]=e,this}deleteAttribute(t){return delete this.attributes[t],this}hasAttribute(t){return this.attributes[t]!==void 0}addGroup(t,e,i=0){this.groups.push({start:t,count:e,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(t,e){this.drawRange.start=t,this.drawRange.count=e}applyMatrix4(t){let e=this.attributes.position;e!==void 0&&(e.applyMatrix4(t),e.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let r=new pe().getNormalMatrix(t);i.applyNormalMatrix(r),i.needsUpdate=!0}let s=this.attributes.tangent;return s!==void 0&&(s.transformDirection(t),s.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this._transformed=!0,this}applyQuaternion(t){return On.makeRotationFromQuaternion(t),this.applyMatrix4(On),this}rotateX(t){return On.makeRotationX(t),this.applyMatrix4(On),this}rotateY(t){return On.makeRotationY(t),this.applyMatrix4(On),this}rotateZ(t){return On.makeRotationZ(t),this.applyMatrix4(On),this}translate(t,e,i){return On.makeTranslation(t,e,i),this.applyMatrix4(On),this}scale(t,e,i){return On.makeScale(t,e,i),this.applyMatrix4(On),this}lookAt(t){return nh.lookAt(t),nh.updateMatrix(),this.applyMatrix4(nh.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(Qs).negate(),this.translate(Qs.x,Qs.y,Qs.z),this}setFromPoints(t){let e=this.getAttribute("position");if(e===void 0){let i=[];for(let s=0,r=t.length;s<r;s++){let o=t[s];i.push(o.x,o.y,o.z||0)}this.setAttribute("position",new we(i,3))}else{let i=Math.min(t.length,e.count);for(let s=0;s<i;s++){let r=t[s];e.setXYZ(s,r.x,r.y,r.z||0)}t.length>e.count&&oe("BufferGeometry: Buffer size too small for points data. Use .dispose() and create a new geometry."),e.needsUpdate=!0}return this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new ri);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){le("BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new Y(-1/0,-1/0,-1/0),new Y(1/0,1/0,1/0));return}if(t!==void 0){if(this.boundingBox.setFromBufferAttribute(t),e)for(let i=0,s=e.length;i<s;i++){let r=e[i];Tn.setFromBufferAttribute(r),this.morphTargetsRelative?(sn.addVectors(this.boundingBox.min,Tn.min),this.boundingBox.expandByPoint(sn),sn.addVectors(this.boundingBox.max,Tn.max),this.boundingBox.expandByPoint(sn)):(this.boundingBox.expandByPoint(Tn.min),this.boundingBox.expandByPoint(Tn.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&le('BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new $i);let t=this.attributes.position,e=this.morphAttributes.position;if(t&&t.isGLBufferAttribute){le("BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new Y,1/0);return}if(t){let i=this.boundingSphere.center;if(Tn.setFromBufferAttribute(t),e)for(let r=0,o=e.length;r<o;r++){let a=e[r];Or.setFromBufferAttribute(a),this.morphTargetsRelative?(sn.addVectors(Tn.min,Or.min),Tn.expandByPoint(sn),sn.addVectors(Tn.max,Or.max),Tn.expandByPoint(sn)):(Tn.expandByPoint(Or.min),Tn.expandByPoint(Or.max))}Tn.getCenter(i);let s=0;for(let r=0,o=t.count;r<o;r++)sn.fromBufferAttribute(t,r),s=Math.max(s,i.distanceToSquared(sn));if(e)for(let r=0,o=e.length;r<o;r++){let a=e[r],l=this.morphTargetsRelative;for(let c=0,h=a.count;c<h;c++)sn.fromBufferAttribute(a,c),l&&(Qs.fromBufferAttribute(t,c),sn.add(Qs)),s=Math.max(s,i.distanceToSquared(sn))}this.boundingSphere.radius=Math.sqrt(s),isNaN(this.boundingSphere.radius)&&le('BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let t=this.index,e=this.attributes;if(t===null||e.position===void 0||e.normal===void 0||e.uv===void 0){le("BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=e.position,s=e.normal,r=e.uv,o=this.getAttribute("tangent");(o===void 0||o.count!==i.count)&&(o=new qn(new Float32Array(4*i.count),4),this.setAttribute("tangent",o));let a=[],l=[],c=new Uint8Array(i.count);for(let E=0;E<i.count;E++)a[E]=new Y,l[E]=new Y;let h=new Y,d=new Y,u=new Y,f=new wt,_=new wt,b=new wt,m=new Y,g=new Y;function x(E,A,C){c[E]=c[A]=c[C]=1,h.fromBufferAttribute(i,E),d.fromBufferAttribute(i,A),u.fromBufferAttribute(i,C),f.fromBufferAttribute(r,E),_.fromBufferAttribute(r,A),b.fromBufferAttribute(r,C),d.sub(h),u.sub(h),_.sub(f),b.sub(f);let F=1/(_.x*b.y-b.x*_.y);isFinite(F)&&(m.copy(d).multiplyScalar(b.y).addScaledVector(u,-_.y).multiplyScalar(F),g.copy(u).multiplyScalar(_.x).addScaledVector(d,-b.x).multiplyScalar(F),a[E].add(m),a[A].add(m),a[C].add(m),l[E].add(g),l[A].add(g),l[C].add(g))}let M=this.groups;M.length===0&&(M=[{start:0,count:t.count}]);for(let E=0,A=M.length;E<A;++E){let C=M[E],F=C.start,H=C.count;for(let L=F,O=F+H;L<O;L+=3)x(t.getX(L+0),t.getX(L+1),t.getX(L+2))}let v=new Y,R=new Y,w=new Y,p=new Y;function y(E){w.fromBufferAttribute(s,E),p.copy(w);let A=a[E];v.copy(A),v.sub(w.multiplyScalar(w.dot(A))).normalize(),R.crossVectors(p,A);let F=R.dot(l[E])<0?-1:1;o.setXYZW(E,v.x,v.y,v.z,F)}for(let E=0,A=i.count;E<A;++E)c[E]&&y(E);this._transformed=!0}computeVertexNormals(){let t=this.index,e=this.getAttribute("position");if(e!==void 0){let i=this.getAttribute("normal");if(i===void 0||i.count!==e.count)i=new qn(new Float32Array(e.count*3),3),this.setAttribute("normal",i);else for(let u=0,f=i.count;u<f;u++)i.setXYZ(u,0,0,0);let s=new Y,r=new Y,o=new Y,a=new Y,l=new Y,c=new Y,h=new Y,d=new Y;if(t)for(let u=0,f=t.count;u<f;u+=3){let _=t.getX(u+0),b=t.getX(u+1),m=t.getX(u+2);s.fromBufferAttribute(e,_),r.fromBufferAttribute(e,b),o.fromBufferAttribute(e,m),h.subVectors(o,r),d.subVectors(s,r),h.cross(d),a.fromBufferAttribute(i,_),l.fromBufferAttribute(i,b),c.fromBufferAttribute(i,m),a.add(h),l.add(h),c.add(h),i.setXYZ(_,a.x,a.y,a.z),i.setXYZ(b,l.x,l.y,l.z),i.setXYZ(m,c.x,c.y,c.z)}else for(let u=0,f=e.count;u<f;u+=3)s.fromBufferAttribute(e,u+0),r.fromBufferAttribute(e,u+1),o.fromBufferAttribute(e,u+2),h.subVectors(o,r),d.subVectors(s,r),h.cross(d),i.setXYZ(u+0,h.x,h.y,h.z),i.setXYZ(u+1,h.x,h.y,h.z),i.setXYZ(u+2,h.x,h.y,h.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let t=this.attributes.normal;for(let e=0,i=t.count;e<i;e++)sn.fromBufferAttribute(t,e),sn.normalize(),t.setXYZ(e,sn.x,sn.y,sn.z)}toNonIndexed(){function t(a,l){let c=a.array,h=a.itemSize,d=a.normalized,u=new c.constructor(l.length*h),f=0,_=0;for(let b=0,m=l.length;b<m;b++){a.isInterleavedBufferAttribute?f=l[b]*a.data.stride+a.offset:f=l[b]*h;for(let g=0;g<h;g++)u[_++]=c[f++]}return new qn(u,h,d)}if(this.index===null)return oe("BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let e=new n,i=this.index.array,s=this.attributes;for(let a in s){let l=s[a],c=t(l,i);e.setAttribute(a,c)}let r=this.morphAttributes;for(let a in r){let l=[],c=r[a];for(let h=0,d=c.length;h<d;h++){let u=c[h],f=t(u,i);l.push(f)}e.morphAttributes[a]=l}e.morphTargetsRelative=this.morphTargetsRelative;let o=this.groups;for(let a=0,l=o.length;a<l;a++){let c=o[a];e.addGroup(c.start,c.count,c.materialIndex)}return e}toJSON(){let t={metadata:{version:4.7,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(t.uuid=this.uuid,t.type=this.parameters!==void 0&&this._transformed===!0?"BufferGeometry":this.type,t.name=this.name,Object.keys(this.userData).length>0&&(t.userData=this.userData),this.parameters!==void 0&&this._transformed!==!0){let l=this.parameters;for(let c in l)l[c]!==void 0&&(t[c]=l[c]);return t}t.data={attributes:{}};let e=this.index;e!==null&&(t.data.index={type:e.array.constructor.name,array:Array.prototype.slice.call(e.array)});let i=this.attributes;for(let l in i){let c=i[l];t.data.attributes[l]=c.toJSON(t.data)}let s={},r=!1;for(let l in this.morphAttributes){let c=this.morphAttributes[l],h=[];for(let d=0,u=c.length;d<u;d++){let f=c[d];h.push(f.toJSON(t.data))}h.length>0&&(s[l]=h,r=!0)}r&&(t.data.morphAttributes=s,t.data.morphTargetsRelative=this.morphTargetsRelative);let o=this.groups;o.length>0&&(t.data.groups=JSON.parse(JSON.stringify(o)));let a=this.boundingSphere;return a!==null&&(t.data.boundingSphere=a.toJSON()),t}clone(){return new this.constructor().copy(this)}copy(t){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let e={};this.name=t.name;let i=t.index;i!==null&&this.setIndex(i.clone());let s=t.attributes;for(let c in s){let h=s[c];this.setAttribute(c,h.clone(e))}let r=t.morphAttributes;for(let c in r){let h=[],d=r[c];for(let u=0,f=d.length;u<f;u++)h.push(d[u].clone(e));this.morphAttributes[c]=h}this.morphTargetsRelative=t.morphTargetsRelative;let o=t.groups;for(let c=0,h=o.length;c<h;c++){let d=o[c];this.addGroup(d.start,d.count,d.materialIndex)}let a=t.boundingBox;a!==null&&(this.boundingBox=a.clone());let l=t.boundingSphere;return l!==null&&(this.boundingSphere=l.clone()),this.drawRange.start=t.drawRange.start,this.drawRange.count=t.drawRange.count,this.userData=t.userData,this._transformed=t._transformed,this}dispose(){this.dispatchEvent({type:"dispose"})}};var ih=new Y,ym=new Y,vm=new pe,En=class{constructor(t=new Y(1,0,0),e=0){this.isPlane=!0,this.normal=t,this.constant=e}set(t,e){return this.normal.copy(t),this.constant=e,this}setComponents(t,e,i,s){return this.normal.set(t,e,i),this.constant=s,this}setFromNormalAndCoplanarPoint(t,e){return this.normal.copy(t),this.constant=-e.dot(this.normal),this}setFromCoplanarPoints(t,e,i){let s=ih.subVectors(i,e).cross(ym.subVectors(t,e)).normalize();return this.setFromNormalAndCoplanarPoint(s,t),this}copy(t){return this.normal.copy(t.normal),this.constant=t.constant,this}normalize(){let t=1/this.normal.length();return this.normal.multiplyScalar(t),this.constant*=t,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(t){return this.normal.dot(t)+this.constant}distanceToSphere(t){return this.distanceToPoint(t.center)-t.radius}projectPoint(t,e){return e.copy(t).addScaledVector(this.normal,-this.distanceToPoint(t))}intersectLine(t,e,i=!0){let s=t.delta(ih),r=this.normal.dot(s);if(r===0)return this.distanceToPoint(t.start)===0?e.copy(t.start):null;let o=-(t.start.dot(this.normal)+this.constant)/r;return i===!0&&(o<0||o>1)?null:e.copy(t.start).addScaledVector(s,o)}intersectsLine(t){let e=this.distanceToPoint(t.start),i=this.distanceToPoint(t.end);return e<0&&i>0||i<0&&e>0}intersectsBox(t){return t.intersectsPlane(this)}intersectsSphere(t){return t.intersectsPlane(this)}coplanarPoint(t){return t.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(t,e){let i=e||vm.getNormalMatrix(t),s=this.coplanarPoint(ih).applyMatrix4(t),r=this.normal.applyMatrix3(i).normalize();return this.constant=-s.dot(r),this}translate(t){return this.constant-=t.dot(this.normal),this}equals(t){return t.normal.equals(this.normal)&&t.constant===this.constant}clone(){return new this.constructor().copy(this)}toJSON(){return{normal:this.normal.toArray(),constant:this.constant}}fromJSON(t){return this.normal.fromArray(t.normal),this.constant=t.constant,this}},Mm=0,wi=class extends si{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:Mm++}),this.uuid=_r(),this.name="",this.type="Material",this.blending=pr,this.side=es,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Ah,this.blendDst=Rh,this.blendEquation=Es,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new ge(0,0,0),this.blendAlpha=0,this.depthFunc=sr,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=ed,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Ia,this.stencilZFail=Ia,this.stencilZPass=Ia,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.allowOverride=!0,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(t){this._alphaTest>0!=t>0&&this.version++,this._alphaTest=t}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(t){if(t!==void 0)for(let e in t){let i=t[e];if(i===void 0){oe(`Material: parameter '${e}' has value of undefined.`);continue}let s=this[e];if(s===void 0){oe(`Material: '${e}' is not a property of THREE.${this.type}.`);continue}s&&s.isColor?s.set(i):s&&s.isVector2&&i&&i.isVector2||s&&s.isEuler&&i&&i.isEuler||s&&s.isVector3&&i&&i.isVector3?s.copy(i):this[e]=i}}toJSON(t){let e=t===void 0||typeof t=="string";e&&(t={textures:{},images:{}});let i={metadata:{version:4.7,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,i.blending=this.blending,i.side=this.side,i.shadowSide=this.shadowSide,i.vertexColors=this.vertexColors,i.opacity=this.opacity,i.transparent=this.transparent,i.blendSrc=this.blendSrc,i.blendDst=this.blendDst,i.blendEquation=this.blendEquation,i.blendSrcAlpha=this.blendSrcAlpha,i.blendDstAlpha=this.blendDstAlpha,i.blendEquationAlpha=this.blendEquationAlpha,i.blendColor=this.blendColor.getHex(),i.blendAlpha=this.blendAlpha,i.depthFunc=this.depthFunc,i.depthTest=this.depthTest,i.depthWrite=this.depthWrite,i.colorWrite=this.colorWrite,i.clipIntersection=this.clipIntersection,i.clipShadows=this.clipShadows,i.stencilWriteMask=this.stencilWriteMask,i.stencilFunc=this.stencilFunc,i.stencilRef=this.stencilRef,i.stencilFuncMask=this.stencilFuncMask,i.stencilFail=this.stencilFail,i.stencilZFail=this.stencilZFail,i.stencilZPass=this.stencilZPass,i.stencilWrite=this.stencilWrite,i.polygonOffset=this.polygonOffset,i.polygonOffsetFactor=this.polygonOffsetFactor,i.polygonOffsetUnits=this.polygonOffsetUnits,i.dithering=this.dithering,i.alphaTest=this.alphaTest,i.alphaHash=this.alphaHash,i.alphaToCoverage=this.alphaToCoverage,i.premultipliedAlpha=this.premultipliedAlpha,i.forceSinglePass=this.forceSinglePass,i.allowOverride=this.allowOverride,i.visible=this.visible,i.toneMapped=this.toneMapped,i.name=this.name,this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.diffuseRoughness!==void 0&&(i.diffuseRoughness=this.diffuseRoughness),this.diffuseRoughnessMap&&this.diffuseRoughnessMap.isTexture&&(i.diffuseRoughnessMap=this.diffuseRoughnessMap.toJSON(t).uuid),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(t).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(t).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(t).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.sheenColorMap&&this.sheenColorMap.isTexture&&(i.sheenColorMap=this.sheenColorMap.toJSON(t).uuid),this.sheenRoughnessMap&&this.sheenRoughnessMap.isTexture&&(i.sheenRoughnessMap=this.sheenRoughnessMap.toJSON(t).uuid),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.retroreflectivity!==void 0&&(i.retroreflectivity=this.retroreflectivity),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessMinimum!==void 0&&(i.iridescenceThicknessMinimum=this.iridescenceThicknessMinimum),this.iridescenceThicknessMaximum!==void 0&&(i.iridescenceThicknessMaximum=this.iridescenceThicknessMaximum),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(t).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(t).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(t).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(t).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(t).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(t).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(t).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(t).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(t).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(t).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(t).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(t).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(t).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(t).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(t).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(t).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(t).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(t).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(t).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(t).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(t).uuid),this.attenuationDistance!==void 0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),Array.isArray(this.clippingPlanes)&&this.clippingPlanes.length>0&&(i.clippingPlanes=this.clippingPlanes.map(r=>r.toJSON())),this.rotation!==void 0&&(i.rotation=this.rotation),this.depthPacking!==void 0&&(i.depthPacking=this.depthPacking),this.linewidth!==void 0&&(i.linewidth=this.linewidth),this.linecap!==void 0&&(i.linecap=this.linecap),this.linejoin!==void 0&&(i.linejoin=this.linejoin),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.wireframe!==void 0&&(i.wireframe=this.wireframe),this.wireframeLinewidth!==void 0&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!==void 0&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!==void 0&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading!==void 0&&(i.flatShading=this.flatShading),this.fog!==void 0&&(i.fog=this.fog),Object.keys(this.userData).length>0&&(i.userData=this.userData);function s(r){let o=[];for(let a in r){let l=r[a];delete l.metadata,o.push(l)}return o}if(e){let r=s(t.textures),o=s(t.images);r.length>0&&(i.textures=r),o.length>0&&(i.images=o)}return i}fromJSON(t,e){if(t.uuid!==void 0&&(this.uuid=t.uuid),t.name!==void 0&&(this.name=t.name),t.color!==void 0&&this.color!==void 0&&this.color.setHex(t.color),t.roughness!==void 0&&(this.roughness=t.roughness),t.metalness!==void 0&&(this.metalness=t.metalness),t.sheen!==void 0&&(this.sheen=t.sheen),t.sheenColor!==void 0&&(this.sheenColor=new ge().setHex(t.sheenColor)),t.sheenRoughness!==void 0&&(this.sheenRoughness=t.sheenRoughness),t.emissive!==void 0&&this.emissive!==void 0&&this.emissive.setHex(t.emissive),t.specular!==void 0&&this.specular!==void 0&&this.specular.setHex(t.specular),t.specularIntensity!==void 0&&(this.specularIntensity=t.specularIntensity),t.specularColor!==void 0&&this.specularColor!==void 0&&this.specularColor.setHex(t.specularColor),t.shininess!==void 0&&(this.shininess=t.shininess),t.clearcoat!==void 0&&(this.clearcoat=t.clearcoat),t.clearcoatRoughness!==void 0&&(this.clearcoatRoughness=t.clearcoatRoughness),t.diffuseRoughness!==void 0&&(this.diffuseRoughness=t.diffuseRoughness),t.dispersion!==void 0&&(this.dispersion=t.dispersion),t.retroreflectivity!==void 0&&(this.retroreflectivity=t.retroreflectivity),t.iridescence!==void 0&&(this.iridescence=t.iridescence),t.iridescenceIOR!==void 0&&(this.iridescenceIOR=t.iridescenceIOR),t.iridescenceThicknessMinimum!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum),t.iridescenceThicknessMaximum!==void 0&&(this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum),t.iridescenceThicknessRange!==void 0&&(this.iridescenceThicknessMinimum=t.iridescenceThicknessRange[0],this.iridescenceThicknessMaximum=t.iridescenceThicknessRange[1]),t.transmission!==void 0&&(this.transmission=t.transmission),t.thickness!==void 0&&(this.thickness=t.thickness),t.attenuationDistance!==void 0&&(this.attenuationDistance=t.attenuationDistance),t.attenuationColor!==void 0&&this.attenuationColor!==void 0&&this.attenuationColor.setHex(t.attenuationColor),t.anisotropy!==void 0&&(this.anisotropy=t.anisotropy),t.anisotropyRotation!==void 0&&(this.anisotropyRotation=t.anisotropyRotation),t.fog!==void 0&&(this.fog=t.fog),t.flatShading!==void 0&&(this.flatShading=t.flatShading),t.blending!==void 0&&(this.blending=t.blending),t.combine!==void 0&&(this.combine=t.combine),t.side!==void 0&&(this.side=t.side),t.shadowSide!==void 0&&(this.shadowSide=t.shadowSide),t.opacity!==void 0&&(this.opacity=t.opacity),t.transparent!==void 0&&(this.transparent=t.transparent),t.alphaTest!==void 0&&(this.alphaTest=t.alphaTest),t.alphaHash!==void 0&&(this.alphaHash=t.alphaHash),t.depthFunc!==void 0&&(this.depthFunc=t.depthFunc),t.depthTest!==void 0&&(this.depthTest=t.depthTest),t.depthWrite!==void 0&&(this.depthWrite=t.depthWrite),t.colorWrite!==void 0&&(this.colorWrite=t.colorWrite),t.clippingPlanes!==void 0&&(this.clippingPlanes=t.clippingPlanes.map(i=>new En().fromJSON(i))),t.clipIntersection!==void 0&&(this.clipIntersection=t.clipIntersection),t.clipShadows!==void 0&&(this.clipShadows=t.clipShadows),t.depthPacking!==void 0&&(this.depthPacking=t.depthPacking),t.blendSrc!==void 0&&(this.blendSrc=t.blendSrc),t.blendDst!==void 0&&(this.blendDst=t.blendDst),t.blendEquation!==void 0&&(this.blendEquation=t.blendEquation),t.blendSrcAlpha!==void 0&&(this.blendSrcAlpha=t.blendSrcAlpha),t.blendDstAlpha!==void 0&&(this.blendDstAlpha=t.blendDstAlpha),t.blendEquationAlpha!==void 0&&(this.blendEquationAlpha=t.blendEquationAlpha),t.blendColor!==void 0&&this.blendColor!==void 0&&this.blendColor.setHex(t.blendColor),t.blendAlpha!==void 0&&(this.blendAlpha=t.blendAlpha),t.stencilWriteMask!==void 0&&(this.stencilWriteMask=t.stencilWriteMask),t.stencilFunc!==void 0&&(this.stencilFunc=t.stencilFunc),t.stencilRef!==void 0&&(this.stencilRef=t.stencilRef),t.stencilFuncMask!==void 0&&(this.stencilFuncMask=t.stencilFuncMask),t.stencilFail!==void 0&&(this.stencilFail=t.stencilFail),t.stencilZFail!==void 0&&(this.stencilZFail=t.stencilZFail),t.stencilZPass!==void 0&&(this.stencilZPass=t.stencilZPass),t.stencilWrite!==void 0&&(this.stencilWrite=t.stencilWrite),t.wireframe!==void 0&&(this.wireframe=t.wireframe),t.wireframeLinewidth!==void 0&&(this.wireframeLinewidth=t.wireframeLinewidth),t.wireframeLinecap!==void 0&&(this.wireframeLinecap=t.wireframeLinecap),t.wireframeLinejoin!==void 0&&(this.wireframeLinejoin=t.wireframeLinejoin),t.rotation!==void 0&&(this.rotation=t.rotation),t.linewidth!==void 0&&(this.linewidth=t.linewidth),t.linecap!==void 0&&(this.linecap=t.linecap),t.linejoin!==void 0&&(this.linejoin=t.linejoin),t.dashSize!==void 0&&(this.dashSize=t.dashSize),t.gapSize!==void 0&&(this.gapSize=t.gapSize),t.scale!==void 0&&(this.scale=t.scale),t.polygonOffset!==void 0&&(this.polygonOffset=t.polygonOffset),t.polygonOffsetFactor!==void 0&&(this.polygonOffsetFactor=t.polygonOffsetFactor),t.polygonOffsetUnits!==void 0&&(this.polygonOffsetUnits=t.polygonOffsetUnits),t.dithering!==void 0&&(this.dithering=t.dithering),t.alphaToCoverage!==void 0&&(this.alphaToCoverage=t.alphaToCoverage),t.premultipliedAlpha!==void 0&&(this.premultipliedAlpha=t.premultipliedAlpha),t.forceSinglePass!==void 0&&(this.forceSinglePass=t.forceSinglePass),t.allowOverride!==void 0&&(this.allowOverride=t.allowOverride),t.visible!==void 0&&(this.visible=t.visible),t.toneMapped!==void 0&&(this.toneMapped=t.toneMapped),t.userData!==void 0&&(this.userData=t.userData),t.vertexColors!==void 0&&(typeof t.vertexColors=="number"?this.vertexColors=t.vertexColors>0:this.vertexColors=t.vertexColors),t.size!==void 0&&(this.size=t.size),t.sizeAttenuation!==void 0&&(this.sizeAttenuation=t.sizeAttenuation),t.map!==void 0&&(this.map=e[t.map]||null),t.matcap!==void 0&&(this.matcap=e[t.matcap]||null),t.alphaMap!==void 0&&(this.alphaMap=e[t.alphaMap]||null),t.bumpMap!==void 0&&(this.bumpMap=e[t.bumpMap]||null),t.bumpScale!==void 0&&(this.bumpScale=t.bumpScale),t.normalMap!==void 0&&(this.normalMap=e[t.normalMap]||null),t.normalMapType!==void 0&&(this.normalMapType=t.normalMapType),t.normalScale!==void 0){let i=t.normalScale;Array.isArray(i)===!1&&(i=[i,i]),this.normalScale=new wt().fromArray(i)}return t.displacementMap!==void 0&&(this.displacementMap=e[t.displacementMap]||null),t.displacementScale!==void 0&&(this.displacementScale=t.displacementScale),t.displacementBias!==void 0&&(this.displacementBias=t.displacementBias),t.roughnessMap!==void 0&&(this.roughnessMap=e[t.roughnessMap]||null),t.metalnessMap!==void 0&&(this.metalnessMap=e[t.metalnessMap]||null),t.emissiveMap!==void 0&&(this.emissiveMap=e[t.emissiveMap]||null),t.emissiveIntensity!==void 0&&(this.emissiveIntensity=t.emissiveIntensity),t.specularMap!==void 0&&(this.specularMap=e[t.specularMap]||null),t.specularIntensityMap!==void 0&&(this.specularIntensityMap=e[t.specularIntensityMap]||null),t.specularColorMap!==void 0&&(this.specularColorMap=e[t.specularColorMap]||null),t.envMap!==void 0&&(this.envMap=e[t.envMap]||null),t.envMapRotation!==void 0&&this.envMapRotation.fromArray(t.envMapRotation),t.envMapIntensity!==void 0&&(this.envMapIntensity=t.envMapIntensity),t.reflectivity!==void 0&&(this.reflectivity=t.reflectivity),t.refractionRatio!==void 0&&(this.refractionRatio=t.refractionRatio),t.lightMap!==void 0&&(this.lightMap=e[t.lightMap]||null),t.lightMapIntensity!==void 0&&(this.lightMapIntensity=t.lightMapIntensity),t.aoMap!==void 0&&(this.aoMap=e[t.aoMap]||null),t.aoMapIntensity!==void 0&&(this.aoMapIntensity=t.aoMapIntensity),t.gradientMap!==void 0&&(this.gradientMap=e[t.gradientMap]||null),t.clearcoatMap!==void 0&&(this.clearcoatMap=e[t.clearcoatMap]||null),t.clearcoatRoughnessMap!==void 0&&(this.clearcoatRoughnessMap=e[t.clearcoatRoughnessMap]||null),t.clearcoatNormalMap!==void 0&&(this.clearcoatNormalMap=e[t.clearcoatNormalMap]||null),t.clearcoatNormalScale!==void 0&&(this.clearcoatNormalScale=new wt().fromArray(t.clearcoatNormalScale)),t.diffuseRoughnessMap!==void 0&&(this.diffuseRoughnessMap=e[t.diffuseRoughnessMap]||null),t.iridescenceMap!==void 0&&(this.iridescenceMap=e[t.iridescenceMap]||null),t.iridescenceThicknessMap!==void 0&&(this.iridescenceThicknessMap=e[t.iridescenceThicknessMap]||null),t.transmissionMap!==void 0&&(this.transmissionMap=e[t.transmissionMap]||null),t.thicknessMap!==void 0&&(this.thicknessMap=e[t.thicknessMap]||null),t.anisotropyMap!==void 0&&(this.anisotropyMap=e[t.anisotropyMap]||null),t.sheenColorMap!==void 0&&(this.sheenColorMap=e[t.sheenColorMap]||null),t.sheenRoughnessMap!==void 0&&(this.sheenRoughnessMap=e[t.sheenRoughnessMap]||null),this}clone(){return new this.constructor().copy(this)}copy(t){this.name=t.name,this.blending=t.blending,this.side=t.side,this.vertexColors=t.vertexColors,this.opacity=t.opacity,this.transparent=t.transparent,this.blendSrc=t.blendSrc,this.blendDst=t.blendDst,this.blendEquation=t.blendEquation,this.blendSrcAlpha=t.blendSrcAlpha,this.blendDstAlpha=t.blendDstAlpha,this.blendEquationAlpha=t.blendEquationAlpha,this.blendColor.copy(t.blendColor),this.blendAlpha=t.blendAlpha,this.depthFunc=t.depthFunc,this.depthTest=t.depthTest,this.depthWrite=t.depthWrite,this.stencilWriteMask=t.stencilWriteMask,this.stencilFunc=t.stencilFunc,this.stencilRef=t.stencilRef,this.stencilFuncMask=t.stencilFuncMask,this.stencilFail=t.stencilFail,this.stencilZFail=t.stencilZFail,this.stencilZPass=t.stencilZPass,this.stencilWrite=t.stencilWrite;let e=t.clippingPlanes,i=null;if(e!==null){let s=e.length;i=new Array(s);for(let r=0;r!==s;++r)i[r]=e[r].clone()}return this.clippingPlanes=i,this.clipIntersection=t.clipIntersection,this.clipShadows=t.clipShadows,this.shadowSide=t.shadowSide,this.colorWrite=t.colorWrite,this.precision=t.precision,this.polygonOffset=t.polygonOffset,this.polygonOffsetFactor=t.polygonOffsetFactor,this.polygonOffsetUnits=t.polygonOffsetUnits,this.dithering=t.dithering,this.alphaTest=t.alphaTest,this.alphaHash=t.alphaHash,this.alphaToCoverage=t.alphaToCoverage,this.premultipliedAlpha=t.premultipliedAlpha,this.forceSinglePass=t.forceSinglePass,this.allowOverride=t.allowOverride,this.visible=t.visible,this.toneMapped=t.toneMapped,this.userData=JSON.parse(JSON.stringify(t.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(t){t===!0&&this.version++}};var vi=new Y,sh=new Y,pa=new Y,ma=new Y,Jr=class{constructor(t=new Y,e=new Y(0,0,-1)){this.origin=t,this.direction=e}set(t,e){return this.origin.copy(t),this.direction.copy(e),this}copy(t){return this.origin.copy(t.origin),this.direction.copy(t.direction),this}at(t,e){return e.copy(this.origin).addScaledVector(this.direction,t)}lookAt(t){return this.direction.copy(t).sub(this.origin).normalize(),this}recast(t){return this.origin.copy(this.at(t,vi)),this}closestPointToPoint(t,e){e.subVectors(t,this.origin);let i=e.dot(this.direction);return i<0?e.copy(this.origin):e.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(t){return Math.sqrt(this.distanceSqToPoint(t))}distanceSqToPoint(t){let e=vi.subVectors(t,this.origin).dot(this.direction);return e<0?this.origin.distanceToSquared(t):(vi.copy(this.origin).addScaledVector(this.direction,e),vi.distanceToSquared(t))}distanceSqToSegment(t,e,i,s){sh.copy(t).add(e).multiplyScalar(.5),pa.copy(e).sub(t).normalize(),ma.copy(this.origin).sub(sh);let r=t.distanceTo(e)*.5,o=-this.direction.dot(pa),a=ma.dot(this.direction),l=-ma.dot(pa),c=ma.lengthSq(),h=Math.abs(1-o*o),d,u,f,_;if(h>0)if(d=o*l-a,u=o*a-l,_=r*h,d>=0)if(u>=-_)if(u<=_){let b=1/h;d*=b,u*=b,f=d*(d+o*u+2*a)+u*(o*d+u+2*l)+c}else u=r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;else u=-r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;else u<=-_?(d=Math.max(0,-(-o*r+a)),u=d>0?-r:Math.min(Math.max(-r,-l),r),f=-d*d+u*(u+2*l)+c):u<=_?(d=0,u=Math.min(Math.max(-r,-l),r),f=u*(u+2*l)+c):(d=Math.max(0,-(o*r+a)),u=d>0?r:Math.min(Math.max(-r,-l),r),f=-d*d+u*(u+2*l)+c);else u=o>0?-r:r,d=Math.max(0,-(o*u+a)),f=-d*d+u*(u+2*l)+c;return i&&i.copy(this.origin).addScaledVector(this.direction,d),s&&s.copy(sh).addScaledVector(pa,u),f}intersectSphere(t,e){if(t.radius<0)return null;vi.subVectors(t.center,this.origin);let i=vi.dot(this.direction),s=vi.dot(vi)-i*i,r=t.radius*t.radius;if(s>r)return null;let o=Math.sqrt(r-s),a=i-o,l=i+o;return l<0?null:a<0?this.at(l,e):this.at(a,e)}intersectsSphere(t){return t.radius<0?!1:this.distanceSqToPoint(t.center)<=t.radius*t.radius}distanceToPlane(t){let e=t.normal.dot(this.direction);if(e===0)return t.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(t.normal)+t.constant)/e;return i>=0?i:null}intersectPlane(t,e){let i=this.distanceToPlane(t);return i===null?null:this.at(i,e)}intersectsPlane(t){let e=t.distanceToPoint(this.origin);return e===0||t.normal.dot(this.direction)*e<0}intersectBox(t,e){let i,s,r,o,a,l,c=1/this.direction.x,h=1/this.direction.y,d=1/this.direction.z,u=this.origin;return c>=0?(i=(t.min.x-u.x)*c,s=(t.max.x-u.x)*c):(i=(t.max.x-u.x)*c,s=(t.min.x-u.x)*c),h>=0?(r=(t.min.y-u.y)*h,o=(t.max.y-u.y)*h):(r=(t.max.y-u.y)*h,o=(t.min.y-u.y)*h),i>o||r>s||((r>i||isNaN(i))&&(i=r),(o<s||isNaN(s))&&(s=o),d>=0?(a=(t.min.z-u.z)*d,l=(t.max.z-u.z)*d):(a=(t.max.z-u.z)*d,l=(t.min.z-u.z)*d),i>l||a>s)||((a>i||i!==i)&&(i=a),(l<s||s!==s)&&(s=l),s<0)?null:this.at(i>=0?i:s,e)}intersectsBox(t){return this.intersectBox(t,vi)!==null}intersectTriangle(t,e,i,s,r){let o=this.origin,a=this.direction,l=a.x,c=a.y,h=a.z,d=t.x-o.x,u=t.y-o.y,f=t.z-o.z,_=e.x-o.x,b=e.y-o.y,m=e.z-o.z,g=i.x-o.x,x=i.y-o.y,M=i.z-o.z,v=Math.abs(l),R=Math.abs(c),w=Math.abs(h),p,y,E,A,C,F,H,L,O,G,U,X;if(v>=R&&v>=w?(E=l,F=d,O=_,X=g,l>=0?(p=c,y=h,A=u,C=f,H=b,L=m,G=x,U=M):(p=h,y=c,A=f,C=u,H=m,L=b,G=M,U=x)):R>=w?(E=c,F=u,O=b,X=x,c>=0?(p=h,y=l,A=f,C=d,H=m,L=_,G=M,U=g):(p=l,y=h,A=d,C=f,H=_,L=m,G=g,U=M)):(E=h,F=f,O=m,X=M,h>=0?(p=l,y=c,A=d,C=u,H=_,L=b,G=g,U=x):(p=c,y=l,A=u,C=d,H=b,L=_,G=x,U=g)),E===0)return null;let B=p/E,W=y/E,j=1/E,dt=A-B*F,It=C-W*F,Z=H-B*O,vt=L-W*O,Ut=G-B*X,Ft=U-W*X,Ct=Ut*vt-Ft*Z,Wt=dt*Ft-It*Ut,ve=Z*It-vt*dt;if(s){if(Ct<0||Wt<0||ve<0)return null}else if((Ct<0||Wt<0||ve<0)&&(Ct>0||Wt>0||ve>0))return null;let Jt=Ct+Wt+ve;if(Jt===0)return null;let ce=j*(Ct*F+Wt*O+ve*X);return(Jt>0?ce<0:ce>0)?null:this.at(ce/Jt,r)}applyMatrix4(t){return this.origin.applyMatrix4(t),this.direction.transformDirection(t),this}equals(t){return t.origin.equals(this.origin)&&t.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Ti=class extends wi{constructor(t){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new ge(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.combine=dl,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.fog=t.fog,this}},lf=new Ue,ms=new Jr,ga=new $i,cf=new Y,_a=new Y,xa=new Y,ya=new Y,rh=new Y,va=new Y,hf=new Y,Ma=new Y,Te=class extends Qe{constructor(t=new an,e=new Ti){super(),this.isMesh=!0,this.type="Mesh",this.geometry=t,this.material=e,this.morphTargetDictionary=void 0,this.morphTargetInfluences=void 0,this.count=1,this.updateMorphTargets()}copy(t,e){return super.copy(t,e),t.morphTargetInfluences!==void 0?this.morphTargetInfluences=t.morphTargetInfluences.slice():this.morphTargetInfluences=void 0,t.morphTargetDictionary!==void 0?this.morphTargetDictionary=Object.assign({},t.morphTargetDictionary):this.morphTargetDictionary=void 0,this.material=Array.isArray(t.material)?t.material.slice():t.material,this.geometry=t.geometry,this}updateMorphTargets(){let e=this.geometry.morphAttributes,i=Object.keys(e);if(i.length>0){let s=e[i[0]];if(s!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let r=0,o=s.length;r<o;r++){let a=s[r].name||String(r);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=r}}}}getVertexPosition(t,e){let i=this.geometry,s=i.attributes.position,r=i.morphAttributes.position,o=i.morphTargetsRelative;e.fromBufferAttribute(s,t);let a=this.morphTargetInfluences;if(r&&a){va.set(0,0,0);for(let l=0,c=r.length;l<c;l++){let h=a[l],d=r[l];h!==0&&(rh.fromBufferAttribute(d,t),o?va.addScaledVector(rh,h):va.addScaledVector(rh.sub(e),h))}e.add(va)}return e}intersectsFrustum(t){return t.intersectsObject(this)}raycast(t,e){let i=this.geometry,s=this.material,r=this.matrixWorld;s!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),ga.copy(i.boundingSphere),ga.applyMatrix4(r),ms.copy(t.ray).recast(t.near),!(ga.containsPoint(ms.origin)===!1&&(ms.intersectSphere(ga,cf)===null||ms.origin.distanceToSquared(cf)>(t.far-t.near)**2))&&(lf.copy(r).invert(),ms.copy(t.ray).applyMatrix4(lf),!(i.boundingBox!==null&&ms.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(t,e,ms)))}_computeIntersections(t,e,i){let s,r=this.geometry,o=this.material,a=r.index,l=r.attributes.position,c=r.attributes.uv,h=r.attributes.uv1,d=r.attributes.normal,u=r.groups,f=r.drawRange;if(a!==null)if(Array.isArray(o))for(let _=0,b=u.length;_<b;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,f.start),M=Math.min(a.count,Math.min(m.start+m.count,f.start+f.count));for(let v=x,R=M;v<R;v+=3){let w=a.getX(v),p=a.getX(v+1),y=a.getX(v+2);s=Sa(this,g,t,i,c,h,d,w,p,y),s&&(s.faceIndex=Math.floor(v/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,f.start),b=Math.min(a.count,f.start+f.count);for(let m=_,g=b;m<g;m+=3){let x=a.getX(m),M=a.getX(m+1),v=a.getX(m+2);s=Sa(this,o,t,i,c,h,d,x,M,v),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}else if(l!==void 0)if(Array.isArray(o))for(let _=0,b=u.length;_<b;_++){let m=u[_],g=o[m.materialIndex],x=Math.max(m.start,f.start),M=Math.min(l.count,Math.min(m.start+m.count,f.start+f.count));for(let v=x,R=M;v<R;v+=3){let w=v,p=v+1,y=v+2;s=Sa(this,g,t,i,c,h,d,w,p,y),s&&(s.faceIndex=Math.floor(v/3),s.face.materialIndex=m.materialIndex,e.push(s))}}else{let _=Math.max(0,f.start),b=Math.min(l.count,f.start+f.count);for(let m=_,g=b;m<g;m+=3){let x=m,M=m+1,v=m+2;s=Sa(this,o,t,i,c,h,d,x,M,v),s&&(s.faceIndex=Math.floor(m/3),e.push(s))}}}};function Sm(n,t,e,i,s,r,o,a){let l;if(t.side===ln?l=i.intersectTriangle(o,r,s,!0,a):l=i.intersectTriangle(s,r,o,t.side===es,a),l===null)return null;Ma.copy(a),Ma.applyMatrix4(n.matrixWorld);let c=e.ray.origin.distanceTo(Ma);return c<e.near||c>e.far?null:{distance:c,point:Ma.clone(),object:n}}function Sa(n,t,e,i,s,r,o,a,l,c){n.getVertexPosition(a,_a),n.getVertexPosition(l,xa),n.getVertexPosition(c,ya);let h=Sm(n,t,e,i,_a,xa,ya,hf);if(h){let d=new Y;qi.getBarycoord(hf,_a,xa,ya,d),s&&(h.uv=qi.getInterpolatedAttribute(s,a,l,c,d,new wt)),r&&(h.uv1=qi.getInterpolatedAttribute(r,a,l,c,d,new wt)),o&&(h.normal=qi.getInterpolatedAttribute(o,a,l,c,d,new Y),h.normal.dot(i.direction)>0&&h.normal.multiplyScalar(-1));let u={a,b:l,c,normal:new Y,materialIndex:0};qi.getNormal(_a,xa,ya,u.normal),h.face=u,h.barycoord=d}return h}var Kr=class extends pn{constructor(t=null,e=1,i=1,s,r,o,a,l,c=qe,h=qe,d,u){super(null,o,a,l,c,h,s,r,d,u),this.isDataTexture=!0,this.image={data:t,width:e,height:i},this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var Qr=class extends qn{constructor(t,e,i,s=1){super(t,e,i),this.isInstancedBufferAttribute=!0,this.meshPerAttribute=s}copy(t){return super.copy(t),this.meshPerAttribute=t.meshPerAttribute,this}toJSON(){let t=super.toJSON();return t.meshPerAttribute=this.meshPerAttribute,t.isInstancedBufferAttribute=!0,t}},js=new Ue,uf=new Ue,ba=[],ff=new ri,bm=new Ue,Br=new Te,kr=new $i,ys=class extends Te{constructor(t,e,i){super(t,e),this.isInstancedMesh=!0,this.instanceMatrix=new Qr(new Float32Array(i*16),16),this.instanceColor=null,this.morphTexture=null,this.count=i,this.boundingBox=null,this.boundingSphere=null;for(let s=0;s<i;s++)this.setMatrixAt(s,bm)}computeBoundingBox(){let t=this.geometry,e=this.count;this.boundingBox===null&&(this.boundingBox=new ri),t.boundingBox===null&&t.computeBoundingBox(),this.boundingBox.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,js),ff.copy(t.boundingBox).applyMatrix4(js),this.boundingBox.union(ff)}computeBoundingSphere(){let t=this.geometry,e=this.count;this.boundingSphere===null&&(this.boundingSphere=new $i),t.boundingSphere===null&&t.computeBoundingSphere(),this.boundingSphere.makeEmpty();for(let i=0;i<e;i++)this.getMatrixAt(i,js),kr.copy(t.boundingSphere).applyMatrix4(js),this.boundingSphere.union(kr)}copy(t,e){return super.copy(t,e),this.instanceMatrix.copy(t.instanceMatrix),this.morphTexture=t.morphTexture!==null?t.morphTexture.clone():null,this.instanceColor=t.instanceColor!==null?t.instanceColor.clone():null,this.count=t.count,this.boundingBox=t.boundingBox!==null?t.boundingBox.clone():null,this.boundingSphere=t.boundingSphere!==null?t.boundingSphere.clone():null,this}getColorAt(t,e){return this.instanceColor===null?e.setRGB(1,1,1):e.fromArray(this.instanceColor.array,t*3)}getMatrixAt(t,e){return e.fromArray(this.instanceMatrix.array,t*16)}getMorphAt(t,e){let i=e.morphTargetInfluences,s=this.morphTexture.source.data.data,r=i.length+1,o=t*r+1;for(let a=0;a<i.length;a++)i[a]=s[o+a]}raycast(t,e){let i=this.matrixWorld,s=this.count;if(Br.geometry=this.geometry,Br.material=this.material,Br.material!==void 0&&(this.boundingSphere===null&&this.computeBoundingSphere(),kr.copy(this.boundingSphere),kr.applyMatrix4(i),t.ray.intersectsSphere(kr)!==!1))for(let r=0;r<s;r++){this.getMatrixAt(r,js),uf.multiplyMatrices(i,js),Br.matrixWorld=uf,Br.raycast(t,ba);for(let o=0,a=ba.length;o<a;o++){let l=ba[o];l.instanceId=r,l.object=this,e.push(l)}ba.length=0}}setColorAt(t,e){return this.instanceColor===null&&(this.instanceColor=new Qr(new Float32Array(this.instanceMatrix.count*3).fill(1),3)),e.toArray(this.instanceColor.array,t*3),this}setMatrixAt(t,e){return e.toArray(this.instanceMatrix.array,t*16),this}setMorphAt(t,e){let i=e.morphTargetInfluences,s=i.length+1;this.morphTexture===null&&(this.morphTexture=new Kr(new Float32Array(s*this.count),s,this.count,vl,Hn));let r=this.morphTexture.source.data.data,o=0;for(let c=0;c<i.length;c++)o+=i[c];let a=this.geometry.morphTargetsRelative?1:1-o,l=s*t;return r[l]=a,r.set(i,l+1),this}updateMorphTargets(){}dispose(){super.dispose(),this.instanceMatrix.dispose(),this.instanceColor!==null&&this.instanceColor.dispose(),this.morphTexture!==null&&(this.morphTexture.dispose(),this.morphTexture=null)}},gs=new $i,wm=new wt(.5,.5),wa=new Y,Zi=class{constructor(t=new En,e=new En,i=new En,s=new En,r=new En,o=new En){this.planes=[t,e,i,s,r,o]}set(t,e,i,s,r,o){let a=this.planes;return a[0].copy(t),a[1].copy(e),a[2].copy(i),a[3].copy(s),a[4].copy(r),a[5].copy(o),this}copy(t){let e=this.planes;for(let i=0;i<6;i++)e[i].copy(t.planes[i]);return this}setFromProjectionMatrix(t,e=Bn,i=!1){let s=this.planes,r=t.elements,o=r[0],a=r[1],l=r[2],c=r[3],h=r[4],d=r[5],u=r[6],f=r[7],_=r[8],b=r[9],m=r[10],g=r[11],x=r[12],M=r[13],v=r[14],R=r[15];if(s[0].setComponents(c-o,f-h,g-_,R-x).normalize(),s[1].setComponents(c+o,f+h,g+_,R+x).normalize(),s[2].setComponents(c+a,f+d,g+b,R+M).normalize(),s[3].setComponents(c-a,f-d,g-b,R-M).normalize(),i)s[4].setComponents(l,u,m,v).normalize(),s[5].setComponents(c-l,f-u,g-m,R-v).normalize();else if(s[4].setComponents(c-l,f-u,g-m,R-v).normalize(),e===Bn)s[5].setComponents(c+l,f+u,g+m,R+v).normalize();else if(e===or)s[5].setComponents(l,u,m,v).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+e);return this}intersectsObject(t){if(t.boundingSphere!==void 0)t.boundingSphere===null&&t.computeBoundingSphere(),gs.copy(t.boundingSphere).applyMatrix4(t.matrixWorld);else{let e=t.geometry;e.boundingSphere===null&&e.computeBoundingSphere(),gs.copy(e.boundingSphere).applyMatrix4(t.matrixWorld)}return this.intersectsSphere(gs)}intersectsSprite(t){gs.center.set(0,0,0);let e=wm.distanceTo(t.center);return gs.radius=.7071067811865476+e,gs.applyMatrix4(t.matrixWorld),this.intersectsSphere(gs)}intersectsSphere(t){let e=this.planes,i=t.center,s=-t.radius;for(let r=0;r<6;r++)if(e[r].distanceToPoint(i)<s)return!1;return!0}intersectsBox(t){let e=this.planes;for(let i=0;i<6;i++){let s=e[i];if(wa.x=s.normal.x>0?t.max.x:t.min.x,wa.y=s.normal.y>0?t.max.y:t.min.y,wa.z=s.normal.z>0?t.max.z:t.min.z,s.distanceToPoint(wa)<0)return!1}return!0}containsPoint(t){let e=this.planes;for(let i=0;i<6;i++)if(e[i].distanceToPoint(t)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}},df=new Ue,Xa=class n{constructor(){this.coordinateSystem=Bn,this._frustums=[],this._count=0}setFromArrayCamera(t){let e=t.cameras,i=this._frustums;for(let s=0;s<e.length;s++){let r=e[s];df.multiplyMatrices(r.projectionMatrix,r.matrixWorldInverse),i[s]===void 0&&(i[s]=new Zi),i[s].setFromProjectionMatrix(df,r.coordinateSystem,r.reversedDepth)}return this._count=e.length,this}getFrustum(t){return this._frustums[t]}intersectsObject(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsObject(t))return!0;return!1}intersectsSprite(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSprite(t))return!0;return!1}intersectsSphere(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsSphere(t))return!0;return!1}intersectsBox(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].intersectsBox(t))return!0;return!1}containsPoint(t){let e=this._frustums;for(let i=0;i<this._count;i++)if(e[i].containsPoint(t))return!0;return!1}copy(t){this.coordinateSystem=t.coordinateSystem;let e=this._frustums,i=t._frustums;for(let s=0;s<t._count;s++)e[s]===void 0&&(e[s]=new Zi),e[s].copy(i[s]);return this._count=t._count,this}clone(){return new n().copy(this)}};var jr=class extends pn{constructor(t,e){super({width:t,height:e}),this.isFramebufferTexture=!0,this.magFilter=qe,this.minFilter=qe,this.generateMipmaps=!1,this.needsUpdate=!0}copy(t){return super.copy(t),this.source=new xs(Object.assign({},t.image)),this}};var to=class extends pn{constructor(t=[],e=As,i,s,r,o,a,l,c,h){super(t,e,i,s,r,o,a,l,c,h),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(t){this.image=t}},vs=class extends pn{constructor(t,e,i,s,r,o,a,l,c){super(t,e,i,s,r,o,a,l,c),this.isCanvasTexture=!0,this.needsUpdate=!0}};var Ei=class extends pn{constructor(t,e,i=$n,s,r,o,a=qe,l=qe,c,h=bi,d=1){if(h!==bi&&h!==Pi)throw new Error("THREE.DepthTexture: format must be either THREE.DepthFormat or THREE.DepthStencilFormat");let u={width:t,height:e,depth:d};super(u,s,r,o,a,l,h,i,c),this.isDepthTexture=!0,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(t){return super.copy(t),this.source=new xs(Object.assign({},t.image)),this.compareFunction=t.compareFunction,this}toJSON(t){let e=super.toJSON(t);return e.compareFunction=this.compareFunction,e}},eo=class extends Ei{constructor(t,e=$n,i=As,s,r,o=qe,a=qe,l,c=bi){let h={width:t,height:t,depth:1},d=[h,h,h,h,h,h];super(t,t,e,i,s,r,o,a,l,c),this.image=d,this.isCubeDepthTexture=!0,this.isCubeTexture=!0}get images(){return this.image}set images(t){this.image=t}},no=class extends pn{constructor(t=null){super(),this.sourceTexture=t,this.isExternalTexture=!0}copy(t){return super.copy(t),this.sourceTexture=t.sourceTexture,this}},Yn=class n extends an{constructor(t=1,e=1,i=1,s=1,r=1,o=1){super(),this.type="BoxGeometry",this.parameters={width:t,height:e,depth:i,widthSegments:s,heightSegments:r,depthSegments:o};let a=this;s=Math.floor(s),r=Math.floor(r),o=Math.floor(o);let l=[],c=[],h=[],d=[],u=0,f=0;_("z","y","x",-1,-1,i,e,t,o,r,0),_("z","y","x",1,-1,i,e,-t,o,r,1),_("x","z","y",1,1,t,i,e,s,o,2),_("x","z","y",1,-1,t,i,-e,s,o,3),_("x","y","z",1,-1,t,e,i,s,r,4),_("x","y","z",-1,-1,t,e,-i,s,r,5),this.setIndex(l),this.setAttribute("position",new we(c,3)),this.setAttribute("normal",new we(h,3)),this.setAttribute("uv",new we(d,2));function _(b,m,g,x,M,v,R,w,p,y,E){let A=v/p,C=R/y,F=v/2,H=R/2,L=w/2,O=p+1,G=y+1,U=0,X=0,B=new Y;for(let W=0;W<G;W++){let j=W*C-H;for(let dt=0;dt<O;dt++){let It=dt*A-F;B[b]=It*x,B[m]=j*M,B[g]=L,c.push(B.x,B.y,B.z),B[b]=0,B[m]=0,B[g]=w>0?1:-1,h.push(B.x,B.y,B.z),d.push(dt/p),d.push(1-W/y),U+=1}}for(let W=0;W<y;W++)for(let j=0;j<p;j++){let dt=u+j+O*W,It=u+j+O*(W+1),Z=u+(j+1)+O*(W+1),vt=u+(j+1)+O*W;l.push(dt,It,vt),l.push(It,Z,vt),X+=6}a.addGroup(f,X,E),f+=X,u+=U}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.depth,t.widthSegments,t.heightSegments,t.depthSegments)}};var Ms=class n extends an{constructor(t=1,e=32,i=0,s=Math.PI*2){super(),this.type="CircleGeometry",this.parameters={radius:t,segments:e,thetaStart:i,thetaLength:s},e=Math.max(3,e);let r=[],o=[],a=[],l=[],c=new Y,h=new wt;o.push(0,0,0),a.push(0,0,1),l.push(.5,.5);for(let d=0,u=3;d<=e;d++,u+=3){let f=i+d/e*s;c.x=t*Math.cos(f),c.y=t*Math.sin(f),o.push(c.x,c.y,c.z),a.push(0,0,1),h.x=(o[u]/t+1)/2,h.y=(o[u+1]/t+1)/2,l.push(h.x,h.y)}for(let d=1;d<=e;d++)r.push(d,d+1,0);this.setIndex(r),this.setAttribute("position",new we(o,3)),this.setAttribute("normal",new we(a,3)),this.setAttribute("uv",new we(l,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.segments,t.thetaStart,t.thetaLength)}},io=class n extends an{constructor(t=1,e=1,i=1,s=32,r=1,o=!1,a=0,l=Math.PI*2){super(),this.type="CylinderGeometry",this.parameters={radiusTop:t,radiusBottom:e,height:i,radialSegments:s,heightSegments:r,openEnded:o,thetaStart:a,thetaLength:l};let c=this;s=Math.floor(s),r=Math.floor(r);let h=[],d=[],u=[],f=[],_=0,b=[],m=i/2,g=0;x(),o===!1&&(t>0&&M(!0),e>0&&M(!1)),this.setIndex(h),this.setAttribute("position",new we(d,3)),this.setAttribute("normal",new we(u,3)),this.setAttribute("uv",new we(f,2));function x(){let v=new Y,R=new Y,w=0,p=(e-t)/i;for(let y=0;y<=r;y++){let E=[],A=y/r,C=A*(e-t)+t;for(let F=0;F<=s;F++){let H=F/s,L=H*l+a,O=Math.sin(L),G=Math.cos(L);R.x=C*O,R.y=-A*i+m,R.z=C*G,d.push(R.x,R.y,R.z),v.set(O,p,G).normalize(),u.push(v.x,v.y,v.z),f.push(H,1-A),E.push(_++)}b.push(E)}for(let y=0;y<s;y++)for(let E=0;E<r;E++){let A=b[E][y],C=b[E+1][y],F=b[E+1][y+1],H=b[E][y+1];(t>0||E!==0)&&(h.push(A,C,H),w+=3),(e>0||E!==r-1)&&(h.push(C,F,H),w+=3)}c.addGroup(g,w,0),g+=w}function M(v){let R=_,w=new wt,p=new Y,y=0,E=v===!0?t:e,A=v===!0?1:-1;for(let F=1;F<=s;F++)d.push(0,m*A,0),u.push(0,A,0),f.push(.5,.5),_++;let C=_;for(let F=0;F<=s;F++){let L=F/s*l+a,O=Math.cos(L),G=Math.sin(L);p.x=E*G,p.y=m*A,p.z=E*O,d.push(p.x,p.y,p.z),u.push(0,A,0),w.x=O*.5+.5,w.y=G*.5*A+.5,f.push(w.x,w.y),_++}for(let F=0;F<s;F++){let H=R+F,L=C+F;v===!0?h.push(L,L+1,H):h.push(L+1,L,H),y+=3}c.addGroup(g,y,v===!0?1:2),g+=y}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radiusTop,t.radiusBottom,t.height,t.radialSegments,t.heightSegments,t.openEnded,t.thetaStart,t.thetaLength)}};var Rn=class{constructor(){this.type="Curve",this.arcLengthDivisions=200,this.needsUpdate=!1,this.cacheArcLengths=null}getPoint(){oe("Curve: .getPoint() not implemented.")}getPointAt(t,e){let i=this.getUtoTmapping(t);return this.getPoint(i,e)}getPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return e}getSpacedPoints(t=5){let e=[];for(let i=0;i<=t;i++)e.push(this.getPointAt(i/t));return e}getLength(){let t=this.getLengths();return t[t.length-1]}getLengths(t=this.arcLengthDivisions){if(this.cacheArcLengths&&this.cacheArcLengths.length===t+1&&!this.needsUpdate)return this.cacheArcLengths;this.needsUpdate=!1;let e=[],i,s=this.getPoint(0),r=0;e.push(0);for(let o=1;o<=t;o++)i=this.getPoint(o/t),r+=i.distanceTo(s),e.push(r),s=i;return this.cacheArcLengths=e,e}updateArcLengths(){this.needsUpdate=!0,this.getLengths()}getUtoTmapping(t,e=null){let i=this.getLengths(),s=0,r=i.length,o;e?o=e:o=t*i[r-1];let a=0,l=r-1,c;for(;a<=l;)if(s=Math.floor(a+(l-a)/2),c=i[s]-o,c<0)a=s+1;else if(c>0)l=s-1;else{l=s;break}if(s=l,i[s]===o)return s/(r-1);let h=i[s],u=i[s+1]-h,f=(o-h)/u;return(s+f)/(r-1)}getTangent(t,e){let s=t-1e-4,r=t+1e-4;s<0&&(s=0),r>1&&(r=1);let o=this.getPoint(s),a=this.getPoint(r),l=e||(o.isVector2?new wt:new Y);return l.copy(a).sub(o).normalize(),l}getTangentAt(t,e){let i=this.getUtoTmapping(t);return this.getTangent(i,e)}computeFrenetFrames(t,e=!1){let i=new Y,s=[],r=[],o=[],a=new Y,l=new Ue;for(let f=0;f<=t;f++){let _=f/t;s[f]=this.getTangentAt(_,new Y)}r[0]=new Y,o[0]=new Y;let c=Number.MAX_VALUE,h=Math.abs(s[0].x),d=Math.abs(s[0].y),u=Math.abs(s[0].z);h<=c&&(c=h,i.set(1,0,0)),d<=c&&(c=d,i.set(0,1,0)),u<=c&&i.set(0,0,1),a.crossVectors(s[0],i).normalize(),r[0].crossVectors(s[0],a),o[0].crossVectors(s[0],r[0]);for(let f=1;f<=t;f++){if(r[f]=r[f-1].clone(),o[f]=o[f-1].clone(),a.crossVectors(s[f-1],s[f]),a.length()>Number.EPSILON){a.normalize();let _=Math.acos(Me(s[f-1].dot(s[f]),-1,1));r[f].applyMatrix4(l.makeRotationAxis(a,_))}o[f].crossVectors(s[f],r[f])}if(e===!0){let f=Math.acos(Me(r[0].dot(r[t]),-1,1));f/=t,s[0].dot(a.crossVectors(r[0],r[t]))>0&&(f=-f);for(let _=1;_<=t;_++)r[_].applyMatrix4(l.makeRotationAxis(s[_],f*_)),o[_].crossVectors(s[_],r[_])}return{tangents:s,normals:r,binormals:o}}clone(){return new this.constructor().copy(this)}copy(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}toJSON(){let t={metadata:{version:4.7,type:"Curve",generator:"Curve.toJSON"}};return t.arcLengthDivisions=this.arcLengthDivisions,t.type=this.type,t}fromJSON(t){return this.arcLengthDivisions=t.arcLengthDivisions,this.cacheArcLengths=null,this}},hr=class extends Rn{constructor(t=0,e=0,i=1,s=1,r=0,o=Math.PI*2,a=!1,l=0){super(),this.isEllipseCurve=!0,this.type="EllipseCurve",this.aX=t,this.aY=e,this.xRadius=i,this.yRadius=s,this.aStartAngle=r,this.aEndAngle=o,this.aClockwise=a,this.aRotation=l}getPoint(t,e=new wt){let i=e,s=Math.PI*2,r=this.aEndAngle-this.aStartAngle,o=Math.abs(r)<Number.EPSILON;for(;r<0;)r+=s;for(;r>s;)r-=s;r<Number.EPSILON&&(o?r=0:r=s),this.aClockwise===!0&&!o&&(r===s?r=-s:r=r-s);let a=this.aStartAngle+t*r,l=this.aX+this.xRadius*Math.cos(a),c=this.aY+this.yRadius*Math.sin(a);if(this.aRotation!==0){let h=Math.cos(this.aRotation),d=Math.sin(this.aRotation),u=l-this.aX,f=c-this.aY;l=u*h-f*d+this.aX,c=u*d+f*h+this.aY}return i.set(l,c)}copy(t){return super.copy(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}toJSON(){let t=super.toJSON();return t.aX=this.aX,t.aY=this.aY,t.xRadius=this.xRadius,t.yRadius=this.yRadius,t.aStartAngle=this.aStartAngle,t.aEndAngle=this.aEndAngle,t.aClockwise=this.aClockwise,t.aRotation=this.aRotation,t}fromJSON(t){return super.fromJSON(t),this.aX=t.aX,this.aY=t.aY,this.xRadius=t.xRadius,this.yRadius=t.yRadius,this.aStartAngle=t.aStartAngle,this.aEndAngle=t.aEndAngle,this.aClockwise=t.aClockwise,this.aRotation=t.aRotation,this}},qa=class extends hr{constructor(t,e,i,s,r,o){super(t,e,i,i,s,r,o),this.isArcCurve=!0,this.type="ArcCurve"}};function $h(){let n=0,t=0,e=0,i=0;function s(r,o,a,l){n=r,t=a,e=-3*r+3*o-2*a-l,i=2*r-2*o+a+l}return{initCatmullRom:function(r,o,a,l,c){s(o,a,c*(a-r),c*(l-o))},initNonuniformCatmullRom:function(r,o,a,l,c,h,d){let u=(o-r)/c-(a-r)/(c+h)+(a-o)/h,f=(a-o)/h-(l-o)/(h+d)+(l-a)/d;u*=h,f*=h,s(o,a,u,f)},calc:function(r){let o=r*r,a=o*r;return n+t*r+e*o+i*a}}}var pf=new Y,mf=new Y,oh=new $h,ah=new $h,lh=new $h,Ya=class extends Rn{constructor(t=[],e=!1,i="centripetal",s=.5){super(),this.isCatmullRomCurve3=!0,this.type="CatmullRomCurve3",this.points=t,this.closed=e,this.curveType=i,this.tension=s}getPoint(t,e=new Y){let i=e,s=this.points,r=s.length,o=(r-(this.closed?0:1))*t,a=Math.floor(o),l=o-a;this.closed?a+=a>0?0:(Math.floor(Math.abs(a)/r)+1)*r:l===0&&a===r-1&&(a=r-2,l=1);let c,h;this.closed||a>0?c=s[(a-1)%r]:(mf.subVectors(s[0],s[1]).add(s[0]),c=mf);let d=s[a%r],u=s[(a+1)%r];if(this.closed||a+2<r?h=s[(a+2)%r]:(pf.subVectors(s[r-1],s[r-2]).add(s[r-1]),h=pf),this.curveType==="centripetal"||this.curveType==="chordal"){let f=this.curveType==="chordal"?.5:.25,_=Math.pow(c.distanceToSquared(d),f),b=Math.pow(d.distanceToSquared(u),f),m=Math.pow(u.distanceToSquared(h),f);b<1e-4&&(b=1),_<1e-4&&(_=b),m<1e-4&&(m=b),oh.initNonuniformCatmullRom(c.x,d.x,u.x,h.x,_,b,m),ah.initNonuniformCatmullRom(c.y,d.y,u.y,h.y,_,b,m),lh.initNonuniformCatmullRom(c.z,d.z,u.z,h.z,_,b,m)}else this.curveType==="catmullrom"&&(oh.initCatmullRom(c.x,d.x,u.x,h.x,this.tension),ah.initCatmullRom(c.y,d.y,u.y,h.y,this.tension),lh.initCatmullRom(c.z,d.z,u.z,h.z,this.tension));return i.set(oh.calc(l),ah.calc(l),lh.calc(l)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t.closed=this.closed,t.curveType=this.curveType,t.tension=this.tension,t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new Y().fromArray(s))}return this.closed=t.closed,this.curveType=t.curveType,this.tension=t.tension,this}};function gf(n,t,e,i,s){let r=(i-t)*.5,o=(s-e)*.5,a=n*n,l=n*a;return(2*e-2*i+r+o)*l+(-3*e+3*i-2*r-o)*a+r*n+e}function Tm(n,t){let e=1-n;return e*e*t}function Em(n,t){return 2*(1-n)*n*t}function Am(n,t){return n*n*t}function Hr(n,t,e,i){return Tm(n,t)+Em(n,e)+Am(n,i)}function Rm(n,t){let e=1-n;return e*e*e*t}function Cm(n,t){let e=1-n;return 3*e*e*n*t}function Pm(n,t){return 3*(1-n)*n*n*t}function Im(n,t){return n*n*n*t}function Gr(n,t,e,i,s){return Rm(n,t)+Cm(n,e)+Pm(n,i)+Im(n,s)}var so=class extends Rn{constructor(t=new wt,e=new wt,i=new wt,s=new wt){super(),this.isCubicBezierCurve=!0,this.type="CubicBezierCurve",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new wt){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Gr(t,s.x,r.x,o.x,a.x),Gr(t,s.y,r.y,o.y,a.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},$a=class extends Rn{constructor(t=new Y,e=new Y,i=new Y,s=new Y){super(),this.isCubicBezierCurve3=!0,this.type="CubicBezierCurve3",this.v0=t,this.v1=e,this.v2=i,this.v3=s}getPoint(t,e=new Y){let i=e,s=this.v0,r=this.v1,o=this.v2,a=this.v3;return i.set(Gr(t,s.x,r.x,o.x,a.x),Gr(t,s.y,r.y,o.y,a.y),Gr(t,s.z,r.z,o.z,a.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this.v3.copy(t.v3),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t.v3=this.v3.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this.v3.fromArray(t.v3),this}},ro=class extends Rn{constructor(t=new wt,e=new wt){super(),this.isLineCurve=!0,this.type="LineCurve",this.v1=t,this.v2=e}getPoint(t,e=new wt){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new wt){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},Za=class extends Rn{constructor(t=new Y,e=new Y){super(),this.isLineCurve3=!0,this.type="LineCurve3",this.v1=t,this.v2=e}getPoint(t,e=new Y){let i=e;return t===1?i.copy(this.v2):(i.copy(this.v2).sub(this.v1),i.multiplyScalar(t).add(this.v1)),i}getPointAt(t,e){return this.getPoint(t,e)}getTangent(t,e=new Y){return e.subVectors(this.v2,this.v1).normalize()}getTangentAt(t,e){return this.getTangent(t,e)}copy(t){return super.copy(t),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},oo=class extends Rn{constructor(t=new wt,e=new wt,i=new wt){super(),this.isQuadraticBezierCurve=!0,this.type="QuadraticBezierCurve",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new wt){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(Hr(t,s.x,r.x,o.x),Hr(t,s.y,r.y,o.y)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},Ja=class extends Rn{constructor(t=new Y,e=new Y,i=new Y){super(),this.isQuadraticBezierCurve3=!0,this.type="QuadraticBezierCurve3",this.v0=t,this.v1=e,this.v2=i}getPoint(t,e=new Y){let i=e,s=this.v0,r=this.v1,o=this.v2;return i.set(Hr(t,s.x,r.x,o.x),Hr(t,s.y,r.y,o.y),Hr(t,s.z,r.z,o.z)),i}copy(t){return super.copy(t),this.v0.copy(t.v0),this.v1.copy(t.v1),this.v2.copy(t.v2),this}toJSON(){let t=super.toJSON();return t.v0=this.v0.toArray(),t.v1=this.v1.toArray(),t.v2=this.v2.toArray(),t}fromJSON(t){return super.fromJSON(t),this.v0.fromArray(t.v0),this.v1.fromArray(t.v1),this.v2.fromArray(t.v2),this}},ao=class extends Rn{constructor(t=[]){super(),this.isSplineCurve=!0,this.type="SplineCurve",this.points=t}getPoint(t,e=new wt){let i=e,s=this.points,r=(s.length-1)*t,o=Math.floor(r),a=r-o,l=s[o===0?o:o-1],c=s[o],h=s[o>s.length-2?s.length-1:o+1],d=s[o>s.length-3?s.length-1:o+2];return i.set(gf(a,l.x,c.x,h.x,d.x),gf(a,l.y,c.y,h.y,d.y)),i}copy(t){super.copy(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.points=[];for(let e=0,i=this.points.length;e<i;e++){let s=this.points[e];t.points.push(s.toArray())}return t}fromJSON(t){super.fromJSON(t),this.points=[];for(let e=0,i=t.points.length;e<i;e++){let s=t.points[e];this.points.push(new wt().fromArray(s))}return this}},ph=Object.freeze({__proto__:null,ArcCurve:qa,CatmullRomCurve3:Ya,CubicBezierCurve:so,CubicBezierCurve3:$a,EllipseCurve:hr,LineCurve:ro,LineCurve3:Za,QuadraticBezierCurve:oo,QuadraticBezierCurve3:Ja,SplineCurve:ao}),Ka=class extends Rn{constructor(){super(),this.type="CurvePath",this.curves=[],this.autoClose=!1,this.cacheLengths=null}add(t){this.curves.push(t)}closePath(){let t=this.curves[0].getPoint(0),e=this.curves[this.curves.length-1].getPoint(1);if(!t.equals(e)){let i=t.isVector2===!0?"LineCurve":"LineCurve3";this.curves.push(new ph[i](e,t))}return this}getPoint(t,e){let i=t*this.getLength(),s=this.getCurveLengths(),r=0;for(;r<s.length;){if(s[r]>=i){let o=s[r]-i,a=this.curves[r],l=a.getLength(),c=l===0?0:1-o/l;return a.getPointAt(c,e)}r++}return null}getLength(){let t=this.getCurveLengths();return t[t.length-1]}updateArcLengths(){this.needsUpdate=!0,this.cacheLengths=null,this.getCurveLengths()}getCurveLengths(){if(this.cacheLengths&&this.cacheLengths.length===this.curves.length)return this.cacheLengths;let t=[],e=0;for(let i=0,s=this.curves.length;i<s;i++)e+=this.curves[i].getLength(),t.push(e);return this.cacheLengths=t,t}getSpacedPoints(t=40){let e=[];for(let i=0;i<=t;i++)e.push(this.getPoint(i/t));return this.autoClose&&e.push(e[0]),e}getPoints(t=12){let e=[],i;for(let s=0,r=this.curves;s<r.length;s++){let o=r[s],a=o.isEllipseCurve?t*2:o.isLineCurve||o.isLineCurve3?1:o.isSplineCurve?t*o.points.length:t,l=o.getPoints(a);for(let c=0;c<l.length;c++){let h=l[c];i&&i.equals(h)||(e.push(h),i=h)}}return this.autoClose&&e.length>1&&!e[e.length-1].equals(e[0])&&e.push(e[0]),e}copy(t){super.copy(t),this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(s.clone())}return this.autoClose=t.autoClose,this.cacheLengths=null,this}toJSON(){let t=super.toJSON();t.autoClose=this.autoClose,t.curves=[];for(let e=0,i=this.curves.length;e<i;e++){let s=this.curves[e];t.curves.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.autoClose=t.autoClose,this.curves=[];for(let e=0,i=t.curves.length;e<i;e++){let s=t.curves[e];this.curves.push(new ph[s.type]().fromJSON(s))}return this.cacheLengths=null,this}},Ji=class extends Ka{constructor(t){super(),this.type="Path",this.currentPoint=new wt,t&&this.setFromPoints(t)}setFromPoints(t){this.moveTo(t[0].x,t[0].y);for(let e=1,i=t.length;e<i;e++)this.lineTo(t[e].x,t[e].y);return this}moveTo(t,e){return this.currentPoint.set(t,e),this}lineTo(t,e){let i=new ro(this.currentPoint.clone(),new wt(t,e));return this.curves.push(i),this.currentPoint.set(t,e),this}quadraticCurveTo(t,e,i,s){let r=new oo(this.currentPoint.clone(),new wt(t,e),new wt(i,s));return this.curves.push(r),this.currentPoint.set(i,s),this}bezierCurveTo(t,e,i,s,r,o){let a=new so(this.currentPoint.clone(),new wt(t,e),new wt(i,s),new wt(r,o));return this.curves.push(a),this.currentPoint.set(r,o),this}splineThru(t){let e=[this.currentPoint.clone()].concat(t),i=new ao(e);return this.curves.push(i),this.currentPoint.copy(t[t.length-1]),this}arc(t,e,i,s,r,o){let a=this.currentPoint.x,l=this.currentPoint.y;return this.absarc(t+a,e+l,i,s,r,o),this}absarc(t,e,i,s,r,o){return this.absellipse(t,e,i,i,s,r,o),this}ellipse(t,e,i,s,r,o,a,l){let c=this.currentPoint.x,h=this.currentPoint.y;return this.absellipse(t+c,e+h,i,s,r,o,a,l),this}absellipse(t,e,i,s,r,o,a,l){let c=new hr(t,e,i,s,r,o,a,l);if(this.curves.length>0){let d=c.getPoint(0);d.equals(this.currentPoint)||this.lineTo(d.x,d.y)}this.curves.push(c);let h=c.getPoint(1);return this.currentPoint.copy(h),this}copy(t){return super.copy(t),this.currentPoint.copy(t.currentPoint),this}toJSON(){let t=super.toJSON();return t.currentPoint=this.currentPoint.toArray(),t}fromJSON(t){return super.fromJSON(t),this.currentPoint.fromArray(t.currentPoint),this}},Ki=class extends Ji{constructor(t){super(t),this.uuid=_r(),this.type="Shape",this.holes=[]}getPointsHoles(t){let e=[];for(let i=0,s=this.holes.length;i<s;i++)e[i]=this.holes[i].getPoints(t);return e}extractPoints(t){return{shape:this.getPoints(t),holes:this.getPointsHoles(t)}}copy(t){super.copy(t),this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(s.clone())}return this}toJSON(){let t=super.toJSON();t.uuid=this.uuid,t.holes=[];for(let e=0,i=this.holes.length;e<i;e++){let s=this.holes[e];t.holes.push(s.toJSON())}return t}fromJSON(t){super.fromJSON(t),this.uuid=t.uuid,this.holes=[];for(let e=0,i=t.holes.length;e<i;e++){let s=t.holes[e];this.holes.push(new Ji().fromJSON(s))}return this}};function Lm(n,t,e=2){let i=t&&t.length,s=i?t[0]*e:n.length,r=pd(n,0,s,e,!0),o=[];if(!r||r.next===r.prev)return o;let a,l,c;if(i&&(r=Om(n,t,r,e)),n.length>80*e){a=n[0],l=n[1];let h=a,d=l;for(let u=e;u<s;u+=e){let f=n[u],_=n[u+1];f<a&&(a=f),_<l&&(l=_),f>h&&(h=f),_>d&&(d=_)}c=Math.max(h-a,d-l),c=c!==0?32767/c:0}return lo(r,o,e,a,l,c,0),o}function pd(n,t,e,i,s){let r;if(s===$m(n,t,e,i)>0)for(let o=t;o<e;o+=i)r=_f(o/i|0,n[o],n[o+1],r);else for(let o=e-i;o>=t;o-=i)r=_f(o/i|0,n[o],n[o+1],r);return r&&ur(r,r.next)&&(ho(r),r=r.next),r}function Ss(n,t){if(!n)return n;t||(t=n);let e=n,i;do if(i=!1,!e.steiner&&(ur(e,e.next)||We(e.prev,e,e.next)===0)){if(ho(e),e=t=e.prev,e===e.next)break;i=!0}else e=e.next;while(i||e!==t);return t}function lo(n,t,e,i,s,r,o){if(!n)return;!o&&r&&Gm(n,i,s,r);let a=n;for(;n.prev!==n.next;){let l=n.prev,c=n.next;if(r?Nm(n,i,s,r):Dm(n)){t.push(l.i,n.i,c.i),ho(n),n=c.next,a=c.next;continue}if(n=c,n===a){o?o===1?(n=Um(Ss(n),t),lo(n,t,e,i,s,r,2)):o===2&&Fm(n,t,e,i,s,r):lo(Ss(n),t,e,i,s,r,1);break}}}function Dm(n){let t=n.prev,e=n,i=n.next;if(We(t,e,i)>=0)return!1;let s=t.x,r=e.x,o=i.x,a=t.y,l=e.y,c=i.y,h=Math.min(s,r,o),d=Math.min(a,l,c),u=Math.max(s,r,o),f=Math.max(a,l,c),_=i.next;for(;_!==t;){if(_.x>=h&&_.x<=u&&_.y>=d&&_.y<=f&&zr(s,a,r,l,o,c,_.x,_.y)&&We(_.prev,_,_.next)>=0)return!1;_=_.next}return!0}function Nm(n,t,e,i){let s=n.prev,r=n,o=n.next;if(We(s,r,o)>=0)return!1;let a=s.x,l=r.x,c=o.x,h=s.y,d=r.y,u=o.y,f=Math.min(a,l,c),_=Math.min(h,d,u),b=Math.max(a,l,c),m=Math.max(h,d,u),g=mh(f,_,t,e,i),x=mh(b,m,t,e,i),M=n.prevZ,v=n.nextZ;for(;M&&M.z>=g&&v&&v.z<=x;){if(M.x>=f&&M.x<=b&&M.y>=_&&M.y<=m&&M!==s&&M!==o&&zr(a,h,l,d,c,u,M.x,M.y)&&We(M.prev,M,M.next)>=0||(M=M.prevZ,v.x>=f&&v.x<=b&&v.y>=_&&v.y<=m&&v!==s&&v!==o&&zr(a,h,l,d,c,u,v.x,v.y)&&We(v.prev,v,v.next)>=0))return!1;v=v.nextZ}for(;M&&M.z>=g;){if(M.x>=f&&M.x<=b&&M.y>=_&&M.y<=m&&M!==s&&M!==o&&zr(a,h,l,d,c,u,M.x,M.y)&&We(M.prev,M,M.next)>=0)return!1;M=M.prevZ}for(;v&&v.z<=x;){if(v.x>=f&&v.x<=b&&v.y>=_&&v.y<=m&&v!==s&&v!==o&&zr(a,h,l,d,c,u,v.x,v.y)&&We(v.prev,v,v.next)>=0)return!1;v=v.nextZ}return!0}function Um(n,t){let e=n;do{let i=e.prev,s=e.next.next;!ur(i,s)&&gd(i,e,e.next,s)&&co(i,s)&&co(s,i)&&(t.push(i.i,e.i,s.i),ho(e),ho(e.next),e=n=s),e=e.next}while(e!==n);return Ss(e)}function Fm(n,t,e,i,s,r){let o=n;do{let a=o.next.next;for(;a!==o.prev;){if(o.i!==a.i&&Xm(o,a)){let l=_d(o,a);o=Ss(o,o.next),l=Ss(l,l.next),lo(o,t,e,i,s,r,0),lo(l,t,e,i,s,r,0);return}a=a.next}o=o.next}while(o!==n)}function Om(n,t,e,i){let s=[];for(let r=0,o=t.length;r<o;r++){let a=t[r]*i,l=r<o-1?t[r+1]*i:n.length,c=pd(n,a,l,i,!1);c===c.next&&(c.steiner=!0),s.push(Wm(c))}s.sort(Bm);for(let r=0;r<s.length;r++)e=km(s[r],e);return e}function Bm(n,t){let e=n.x-t.x;if(e===0&&(e=n.y-t.y,e===0)){let i=(n.next.y-n.y)/(n.next.x-n.x),s=(t.next.y-t.y)/(t.next.x-t.x);e=i-s}return e}function km(n,t){let e=zm(n,t);if(!e)return t;let i=_d(e,n);return Ss(i,i.next),Ss(e,e.next)}function zm(n,t){let e=t,i=n.x,s=n.y,r=-1/0,o;if(ur(n,e))return e;do{if(ur(n,e.next))return e.next;if(s<=e.y&&s>=e.next.y&&e.next.y!==e.y){let d=e.x+(s-e.y)*(e.next.x-e.x)/(e.next.y-e.y);if(d<=i&&d>r&&(r=d,o=e.x<e.next.x?e:e.next,d===i))return o}e=e.next}while(e!==t);if(!o)return null;let a=o,l=o.x,c=o.y,h=1/0;e=o;do{if(i>=e.x&&e.x>=l&&i!==e.x&&md(s<c?i:r,s,l,c,s<c?r:i,s,e.x,e.y)){let d=Math.abs(s-e.y)/(i-e.x);co(e,n)&&(d<h||d===h&&(e.x>o.x||e.x===o.x&&Hm(o,e)))&&(o=e,h=d)}e=e.next}while(e!==a);return o}function Hm(n,t){return We(n.prev,n,t.prev)<0&&We(t.next,n,n.next)<0}function Gm(n,t,e,i){let s=n;do s.z===0&&(s.z=mh(s.x,s.y,t,e,i)),s.prevZ=s.prev,s.nextZ=s.next,s=s.next;while(s!==n);s.prevZ.nextZ=null,s.prevZ=null,Vm(s)}function Vm(n){let t,e=1;do{let i=n,s;n=null;let r=null;for(t=0;i;){t++;let o=i,a=0;for(let c=0;c<e&&(a++,o=o.nextZ,!!o);c++);let l=e;for(;a>0||l>0&&o;)a!==0&&(l===0||!o||i.z<=o.z)?(s=i,i=i.nextZ,a--):(s=o,o=o.nextZ,l--),r?r.nextZ=s:n=s,s.prevZ=r,r=s;i=o}r.nextZ=null,e*=2}while(t>1);return n}function mh(n,t,e,i,s){return n=(n-e)*s|0,t=(t-i)*s|0,n=(n|n<<8)&16711935,n=(n|n<<4)&252645135,n=(n|n<<2)&858993459,n=(n|n<<1)&1431655765,t=(t|t<<8)&16711935,t=(t|t<<4)&252645135,t=(t|t<<2)&858993459,t=(t|t<<1)&1431655765,n|t<<1}function Wm(n){let t=n,e=n;do(t.x<e.x||t.x===e.x&&t.y<e.y)&&(e=t),t=t.next;while(t!==n);return e}function md(n,t,e,i,s,r,o,a){return(s-o)*(t-a)>=(n-o)*(r-a)&&(n-o)*(i-a)>=(e-o)*(t-a)&&(e-o)*(r-a)>=(s-o)*(i-a)}function zr(n,t,e,i,s,r,o,a){return!(n===o&&t===a)&&md(n,t,e,i,s,r,o,a)}function Xm(n,t){return n.next.i!==t.i&&n.prev.i!==t.i&&!qm(n,t)&&(co(n,t)&&co(t,n)&&Ym(n,t)&&(We(n.prev,n,t.prev)||We(n,t.prev,t))||ur(n,t)&&We(n.prev,n,n.next)>0&&We(t.prev,t,t.next)>0)}function We(n,t,e){return(t.y-n.y)*(e.x-t.x)-(t.x-n.x)*(e.y-t.y)}function ur(n,t){return n.x===t.x&&n.y===t.y}function gd(n,t,e,i){let s=Ea(We(n,t,e)),r=Ea(We(n,t,i)),o=Ea(We(e,i,n)),a=Ea(We(e,i,t));return!!(s!==r&&o!==a||s===0&&Ta(n,e,t)||r===0&&Ta(n,i,t)||o===0&&Ta(e,n,i)||a===0&&Ta(e,t,i))}function Ta(n,t,e){return t.x<=Math.max(n.x,e.x)&&t.x>=Math.min(n.x,e.x)&&t.y<=Math.max(n.y,e.y)&&t.y>=Math.min(n.y,e.y)}function Ea(n){return n>0?1:n<0?-1:0}function qm(n,t){let e=n;do{if(e.i!==n.i&&e.next.i!==n.i&&e.i!==t.i&&e.next.i!==t.i&&gd(e,e.next,n,t))return!0;e=e.next}while(e!==n);return!1}function co(n,t){return We(n.prev,n,n.next)<0?We(n,t,n.next)>=0&&We(n,n.prev,t)>=0:We(n,t,n.prev)<0||We(n,n.next,t)<0}function Ym(n,t){let e=n,i=!1,s=(n.x+t.x)/2,r=(n.y+t.y)/2;do e.y>r!=e.next.y>r&&e.next.y!==e.y&&s<(e.next.x-e.x)*(r-e.y)/(e.next.y-e.y)+e.x&&(i=!i),e=e.next;while(e!==n);return i}function _d(n,t){let e=gh(n.i,n.x,n.y),i=gh(t.i,t.x,t.y),s=n.next,r=t.prev;return n.next=t,t.prev=n,e.next=s,s.prev=e,i.next=e,e.prev=i,r.next=i,i.prev=r,i}function _f(n,t,e,i){let s=gh(n,t,e);return i?(s.next=i.next,s.prev=i,i.next.prev=s,i.next=s):(s.prev=s,s.next=s),s}function ho(n){n.next.prev=n.prev,n.prev.next=n.next,n.prevZ&&(n.prevZ.nextZ=n.nextZ),n.nextZ&&(n.nextZ.prevZ=n.prevZ)}function gh(n,t,e){return{i:n,x:t,y:e,prev:null,next:null,z:0,prevZ:null,nextZ:null,steiner:!1}}function $m(n,t,e,i){let s=0;for(let r=t,o=e-i;r<e;r+=i)s+=(n[o]-n[r])*(n[r+1]+n[o+1]),o=r;return s}var _h=class{static triangulate(t,e,i=2){return Lm(t,e,i)}},ii=class n{static area(t){let e=t.length,i=0;for(let s=e-1,r=0;r<e;s=r++)i+=t[s].x*t[r].y-t[r].x*t[s].y;return i*.5}static isClockWise(t){return n.area(t)<0}static triangulateShape(t,e){let i=[],s=[],r=[];xf(t),yf(i,t);let o=t.length;e.forEach(xf);for(let l=0;l<e.length;l++)s.push(o),o+=e[l].length,yf(i,e[l]);let a=_h.triangulate(i,s);for(let l=0;l<a.length;l+=3)r.push(a.slice(l,l+3));return r}};function xf(n){let t=n.length;t>2&&n[t-1].equals(n[0])&&n.pop()}function yf(n,t){for(let e=0;e<t.length;e++)n.push(t[e].x),n.push(t[e].y)}var uo=class n extends an{constructor(t=new Ki([new wt(.5,.5),new wt(-.5,.5),new wt(-.5,-.5),new wt(.5,-.5)]),e={}){super(),this.type="ExtrudeGeometry",this.parameters={shapes:t,options:e},t=Array.isArray(t)?t:[t];let i=this,s=[],r=[];for(let a=0,l=t.length;a<l;a++){let c=t[a];o(c)}this.setAttribute("position",new we(s,3)),this.setAttribute("uv",new we(r,2)),this.computeVertexNormals();function o(a){let l=[],c=e.curveSegments!==void 0?e.curveSegments:12,h=e.steps!==void 0?e.steps:1,d=e.depth!==void 0?e.depth:1,u=e.bevelEnabled!==void 0?e.bevelEnabled:!0,f=e.bevelThickness!==void 0?e.bevelThickness:.2,_=e.bevelSize!==void 0?e.bevelSize:f-.1,b=e.bevelOffset!==void 0?e.bevelOffset:0,m=e.bevelSegments!==void 0?e.bevelSegments:3,g=e.extrudePath,x=e.UVGenerator!==void 0?e.UVGenerator:Zm,M,v=!1,R,w,p,y;if(g){M=g.getSpacedPoints(h),v=!0,u=!1;let ct=g.isCatmullRomCurve3?g.closed:!1;R=g.computeFrenetFrames(h,ct),w=new Y,p=new Y,y=new Y}u||(m=0,f=0,_=0,b=0);let E=a.extractPoints(c),A=E.shape,C=E.holes;if(!ii.isClockWise(A)){A=A.reverse();for(let ct=0,bt=C.length;ct<bt;ct++){let _t=C[ct];ii.isClockWise(_t)&&(C[ct]=_t.reverse())}}function H(ct){let _t=10000000000000001e-36,Ot=ct[0];for(let At=1;At<=ct.length;At++){let he=At%ct.length,Gt=ct[he],de=Gt.x-Ot.x,Xt=Gt.y-Ot.y,Kt=de*de+Xt*Xt,z=Math.max(Math.abs(Gt.x),Math.abs(Gt.y),Math.abs(Ot.x),Math.abs(Ot.y)),Ne=_t*z*z;if(Kt<=Ne){ct.splice(he,1),At--;continue}Ot=Gt}}H(A),C.forEach(H);let L=C.length,O=A;for(let ct=0;ct<L;ct++){let bt=C[ct];A=A.concat(bt)}function G(ct,bt,_t){return bt||le("ExtrudeGeometry: vec does not exist"),ct.clone().addScaledVector(bt,_t)}let U=A.length;function X(ct,bt,_t){let Ot,At,he,Gt=ct.x-bt.x,de=ct.y-bt.y,Xt=_t.x-ct.x,Kt=_t.y-ct.y,z=Gt*Gt+de*de,Ne=Gt*Kt-de*Xt;if(Math.abs(Ne)>Number.EPSILON){let ee=Math.sqrt(z),Re=Math.sqrt(Xt*Xt+Kt*Kt),Lt=bt.x-de/ee,Ce=bt.y+Gt/ee,te=_t.x-Kt/Re,qt=_t.y+Xt/Re,I=((te-Lt)*Kt-(qt-Ce)*Xt)/(Gt*Kt-de*Xt);Ot=Lt+Gt*I-ct.x,At=Ce+de*I-ct.y;let S=Ot*Ot+At*At;if(S<=2)return new wt(Ot,At);he=Math.sqrt(S/2)}else{let ee=!1;Gt>Number.EPSILON?Xt>Number.EPSILON&&(ee=!0):Gt<-Number.EPSILON?Xt<-Number.EPSILON&&(ee=!0):Math.sign(de)===Math.sign(Kt)&&(ee=!0),ee?(Ot=-de,At=Gt,he=Math.sqrt(z)):(Ot=Gt,At=de,he=Math.sqrt(z/2))}return new wt(Ot/he,At/he)}let B=[];for(let ct=0,bt=O.length,_t=bt-1,Ot=ct+1;ct<bt;ct++,_t++,Ot++)_t===bt&&(_t=0),Ot===bt&&(Ot=0),B[ct]=X(O[ct],O[_t],O[Ot]);let W=[],j,dt=B.concat();for(let ct=0,bt=L;ct<bt;ct++){let _t=C[ct];j=[];for(let Ot=0,At=_t.length,he=At-1,Gt=Ot+1;Ot<At;Ot++,he++,Gt++)he===At&&(he=0),Gt===At&&(Gt=0),j[Ot]=X(_t[Ot],_t[he],_t[Gt]);W.push(j),dt=dt.concat(j)}let It;if(m===0)It=ii.triangulateShape(O,C);else{let ct=[],bt=[];for(let _t=0;_t<m;_t++){let Ot=_t/m,At=f*Math.cos(Ot*Math.PI/2),he=_*Math.sin(Ot*Math.PI/2)+b;for(let Gt=0,de=O.length;Gt<de;Gt++){let Xt=G(O[Gt],B[Gt],he);Wt(Xt.x,Xt.y,-At),Ot===0&&ct.push(Xt)}for(let Gt=0,de=L;Gt<de;Gt++){let Xt=C[Gt];j=W[Gt];let Kt=[];for(let z=0,Ne=Xt.length;z<Ne;z++){let ee=G(Xt[z],j[z],he);Wt(ee.x,ee.y,-At),Ot===0&&Kt.push(ee)}Ot===0&&bt.push(Kt)}}It=ii.triangulateShape(ct,bt)}let Z=It.length,vt=_+b;for(let ct=0;ct<U;ct++){let bt=u?G(A[ct],dt[ct],vt):A[ct];v?(p.copy(R.normals[0]).multiplyScalar(bt.x),w.copy(R.binormals[0]).multiplyScalar(bt.y),y.copy(M[0]).add(p).add(w),Wt(y.x,y.y,y.z)):Wt(bt.x,bt.y,0)}for(let ct=1;ct<=h;ct++)for(let bt=0;bt<U;bt++){let _t=u?G(A[bt],dt[bt],vt):A[bt];v?(p.copy(R.normals[ct]).multiplyScalar(_t.x),w.copy(R.binormals[ct]).multiplyScalar(_t.y),y.copy(M[ct]).add(p).add(w),Wt(y.x,y.y,y.z)):Wt(_t.x,_t.y,d/h*ct)}for(let ct=m-1;ct>=0;ct--){let bt=ct/m,_t=f*Math.cos(bt*Math.PI/2),Ot=_*Math.sin(bt*Math.PI/2)+b;for(let At=0,he=O.length;At<he;At++){let Gt=G(O[At],B[At],Ot);Wt(Gt.x,Gt.y,d+_t)}for(let At=0,he=C.length;At<he;At++){let Gt=C[At];j=W[At];for(let de=0,Xt=Gt.length;de<Xt;de++){let Kt=G(Gt[de],j[de],Ot);v?Wt(Kt.x,Kt.y+M[h-1].y,M[h-1].x+_t):Wt(Kt.x,Kt.y,d+_t)}}}Ut(),Ft();function Ut(){let ct=s.length/3;if(u){let bt=0,_t=U*bt;for(let Ot=0;Ot<Z;Ot++){let At=It[Ot];ve(At[2]+_t,At[1]+_t,At[0]+_t)}bt=h+m*2,_t=U*bt;for(let Ot=0;Ot<Z;Ot++){let At=It[Ot];ve(At[0]+_t,At[1]+_t,At[2]+_t)}}else{for(let bt=0;bt<Z;bt++){let _t=It[bt];ve(_t[2],_t[1],_t[0])}for(let bt=0;bt<Z;bt++){let _t=It[bt];ve(_t[0]+U*h,_t[1]+U*h,_t[2]+U*h)}}i.addGroup(ct,s.length/3-ct,0)}function Ft(){let ct=s.length/3,bt=0;Ct(O,bt),bt+=O.length;for(let _t=0,Ot=C.length;_t<Ot;_t++){let At=C[_t];Ct(At,bt),bt+=At.length}i.addGroup(ct,s.length/3-ct,1)}function Ct(ct,bt){let _t=ct.length;for(;--_t>=0;){let Ot=_t,At=_t-1;At<0&&(At=ct.length-1);for(let he=0,Gt=h+m*2;he<Gt;he++){let de=U*he,Xt=U*(he+1),Kt=bt+Ot+de,z=bt+At+de,Ne=bt+At+Xt,ee=bt+Ot+Xt;Jt(Kt,z,Ne,ee)}}}function Wt(ct,bt,_t){l.push(ct),l.push(bt),l.push(_t)}function ve(ct,bt,_t){ce(ct),ce(bt),ce(_t);let Ot=s.length/3,At=x.generateTopUV(i,s,Ot-3,Ot-2,Ot-1);fe(At[0]),fe(At[1]),fe(At[2])}function Jt(ct,bt,_t,Ot){ce(ct),ce(bt),ce(Ot),ce(bt),ce(_t),ce(Ot);let At=s.length/3,he=x.generateSideWallUV(i,s,At-6,At-3,At-2,At-1);fe(he[0]),fe(he[1]),fe(he[3]),fe(he[1]),fe(he[2]),fe(he[3])}function ce(ct){s.push(l[ct*3+0]),s.push(l[ct*3+1]),s.push(l[ct*3+2])}function fe(ct){r.push(ct.x),r.push(ct.y)}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes,i=this.parameters.options;return Jm(e,i,t)}static fromJSON(t,e){let i=[];for(let r=0,o=t.shapes.length;r<o;r++){let a=e[t.shapes[r]];i.push(a)}let s=t.options.extrudePath;return s!==void 0&&(t.options.extrudePath=new ph[s.type]().fromJSON(s)),new n(i,t.options)}},Zm={generateTopUV:function(n,t,e,i,s){let r=t[e*3],o=t[e*3+1],a=t[i*3],l=t[i*3+1],c=t[s*3],h=t[s*3+1];return[new wt(r,o),new wt(a,l),new wt(c,h)]},generateSideWallUV:function(n,t,e,i,s,r){let o=t[e*3],a=t[e*3+1],l=t[e*3+2],c=t[i*3],h=t[i*3+1],d=t[i*3+2],u=t[s*3],f=t[s*3+1],_=t[s*3+2],b=t[r*3],m=t[r*3+1],g=t[r*3+2];return Math.abs(a-h)<Math.abs(o-c)?[new wt(o,1-l),new wt(c,1-d),new wt(u,1-_),new wt(b,1-g)]:[new wt(a,1-l),new wt(h,1-d),new wt(f,1-_),new wt(m,1-g)]}};function Jm(n,t,e){if(e.shapes=[],Array.isArray(n))for(let i=0,s=n.length;i<s;i++){let r=n[i];e.shapes.push(r.uuid)}else e.shapes.push(n.uuid);return e.options=Object.assign({},t),t.extrudePath!==void 0&&(e.options.extrudePath=t.extrudePath.toJSON()),e}var fo=class n extends an{constructor(t=[new wt(0,-.5),new wt(.5,0),new wt(0,.5)],e=12,i=0,s=Math.PI*2){super(),this.type="LatheGeometry",this.parameters={points:t,segments:e,phiStart:i,phiLength:s},e=Math.floor(e),s=Me(s,0,Math.PI*2);let r=[],o=[],a=[],l=[],c=[],h=1/e,d=new Y,u=new wt,f=new Y,_=new Y,b=new Y,m=0,g=0;for(let x=0;x<=t.length-1;x++)switch(x){case 0:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,f.x=g*1,f.y=-m,f.z=g*0,b.copy(f),f.normalize(),l.push(f.x,f.y,f.z);break;case t.length-1:b.normalize(),l.push(b.x,b.y,b.z);break;default:m=t[x+1].x-t[x].x,g=t[x+1].y-t[x].y,f.x=g*1,f.y=-m,f.z=g*0,_.copy(f),f.x+=b.x,f.y+=b.y,f.z+=b.z,f.normalize(),l.push(f.x,f.y,f.z),b.copy(_)}for(let x=0;x<=e;x++){let M=i+x*h*s,v=Math.sin(M),R=Math.cos(M);for(let w=0;w<=t.length-1;w++){d.x=t[w].x*v,d.y=t[w].y,d.z=t[w].x*R,o.push(d.x,d.y,d.z),u.x=x/e,u.y=w/(t.length-1),a.push(u.x,u.y);let p=l[3*w+0]*v,y=l[3*w+1],E=l[3*w+0]*R;c.push(p,y,E)}}for(let x=0;x<e;x++)for(let M=0;M<t.length-1;M++){let v=M+x*t.length,R=v,w=v+t.length,p=v+t.length+1,y=v+1;r.push(R,w,y),r.push(p,y,w)}this.setIndex(r),this.setAttribute("position",new we(o,3)),this.setAttribute("uv",new we(a,2)),this.setAttribute("normal",new we(c,3))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.points,t.segments,t.phiStart,t.phiLength)}};var Ai=class n extends an{constructor(t=1,e=1,i=1,s=1){super(),this.type="PlaneGeometry",this.parameters={width:t,height:e,widthSegments:i,heightSegments:s};let r=t/2,o=e/2,a=Math.floor(i),l=Math.floor(s),c=a+1,h=l+1,d=t/a,u=e/l,f=[],_=[],b=[],m=[];for(let g=0;g<h;g++){let x=g*u-o;for(let M=0;M<c;M++){let v=M*d-r;_.push(v,-x,0),b.push(0,0,1),m.push(M/a),m.push(1-g/l)}}for(let g=0;g<l;g++)for(let x=0;x<a;x++){let M=x+c*g,v=x+c*(g+1),R=x+1+c*(g+1),w=x+1+c*g;f.push(M,v,w),f.push(v,R,w)}this.setIndex(f),this.setAttribute("position",new we(_,3)),this.setAttribute("normal",new we(b,3)),this.setAttribute("uv",new we(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.width,t.height,t.widthSegments,t.heightSegments)}},Ri=class n extends an{constructor(t=.5,e=1,i=32,s=1,r=0,o=Math.PI*2){super(),this.type="RingGeometry",this.parameters={innerRadius:t,outerRadius:e,thetaSegments:i,phiSegments:s,thetaStart:r,thetaLength:o},i=Math.max(3,i),s=Math.max(1,s);let a=[],l=[],c=[],h=[],d=t,u=(e-t)/s,f=new Y,_=new wt;for(let b=0;b<=s;b++){for(let m=0;m<=i;m++){let g=r+m/i*o;f.x=d*Math.cos(g),f.y=d*Math.sin(g),l.push(f.x,f.y,f.z),c.push(0,0,1),_.x=(f.x/e+1)/2,_.y=(f.y/e+1)/2,h.push(_.x,_.y)}d+=u}for(let b=0;b<s;b++){let m=b*(i+1);for(let g=0;g<i;g++){let x=g+m,M=x,v=x+i+1,R=x+i+2,w=x+1;a.push(M,v,w),a.push(v,R,w)}}this.setIndex(a),this.setAttribute("position",new we(l,3)),this.setAttribute("normal",new we(c,3)),this.setAttribute("uv",new we(h,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.innerRadius,t.outerRadius,t.thetaSegments,t.phiSegments,t.thetaStart,t.thetaLength)}},po=class n extends an{constructor(t=new Ki([new wt(0,.5),new wt(-.5,-.5),new wt(.5,-.5)]),e=12){super(),this.type="ShapeGeometry",this.parameters={shapes:t,curveSegments:e};let i=[],s=[],r=[],o=[],a=0,l=0;if(Array.isArray(t)===!1)c(t);else for(let h=0;h<t.length;h++)c(t[h]),this.addGroup(a,l,h),a+=l,l=0;this.setIndex(i),this.setAttribute("position",new we(s,3)),this.setAttribute("normal",new we(r,3)),this.setAttribute("uv",new we(o,2));function c(h){let d=s.length/3,u=h.extractPoints(e),f=u.shape,_=u.holes;ii.isClockWise(f)===!1&&(f=f.reverse());for(let m=0,g=_.length;m<g;m++){let x=_[m];ii.isClockWise(x)===!0&&(_[m]=x.reverse())}let b=ii.triangulateShape(f,_);for(let m=0,g=_.length;m<g;m++){let x=_[m];f=f.concat(x)}for(let m=0,g=f.length;m<g;m++){let x=f[m];s.push(x.x,x.y,0),r.push(0,0,1),o.push(x.x,x.y)}for(let m=0,g=b.length;m<g;m++){let x=b[m],M=x[0]+d,v=x[1]+d,R=x[2]+d;i.push(M,v,R),l+=3}}}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}toJSON(){let t=super.toJSON(),e=this.parameters.shapes;return Km(e,t)}static fromJSON(t,e){let i=[];for(let s=0,r=t.shapes.length;s<r;s++){let o=e[t.shapes[s]];i.push(o)}return new n(i,t.curveSegments)}};function Km(n,t){if(t.shapes=[],Array.isArray(n))for(let e=0,i=n.length;e<i;e++){let s=n[e];t.shapes.push(s.uuid)}else t.shapes.push(n.uuid);return t}var mo=class n extends an{constructor(t=1,e=32,i=16,s=0,r=Math.PI*2,o=0,a=Math.PI){super(),this.type="SphereGeometry",this.parameters={radius:t,widthSegments:e,heightSegments:i,phiStart:s,phiLength:r,thetaStart:o,thetaLength:a},e=Math.max(3,Math.floor(e)),i=Math.max(2,Math.floor(i));let l=Math.min(o+a,Math.PI),c=0,h=[],d=new Y,u=new Y,f=[],_=[],b=[],m=[];for(let g=0;g<=i;g++){let x=[],M=g/i,v=o+M*a,R=t*Math.cos(v),w=Math.sqrt(t*t-R*R),p=0;g===0&&o===0?p=.5/e:g===i&&l===Math.PI&&(p=-.5/e);for(let y=0;y<=e;y++){let E=y/e,A=s+E*r;d.x=-w*Math.cos(A),d.y=R,d.z=w*Math.sin(A),_.push(d.x,d.y,d.z),u.copy(d).normalize(),b.push(u.x,u.y,u.z),m.push(E+p,1-M),x.push(c++)}h.push(x)}for(let g=0;g<i;g++)for(let x=0;x<e;x++){let M=h[g][x+1],v=h[g][x],R=h[g+1][x],w=h[g+1][x+1];(g!==0||o>0)&&f.push(M,v,w),(g!==i-1||l<Math.PI)&&f.push(v,R,w)}this.setIndex(f),this.setAttribute("position",new we(_,3)),this.setAttribute("normal",new we(b,3)),this.setAttribute("uv",new we(m,2))}copy(t){return super.copy(t),this.parameters=Object.assign({},t.parameters),this}static fromJSON(t){return new n(t.radius,t.widthSegments,t.heightSegments,t.phiStart,t.phiLength,t.thetaStart,t.thetaLength)}};function Cs(n){let t={};for(let e in n){t[e]={};for(let i in n[e]){let s=n[e][i];if(vf(s))s.isRenderTargetTexture?(oe("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),t[e][i]=null):t[e][i]=s.clone();else if(Array.isArray(s))if(vf(s[0])){let r=[];for(let o=0,a=s.length;o<a;o++)r[o]=s[o].clone();t[e][i]=r}else t[e][i]=s.slice();else t[e][i]=s}}return t}function mn(n){let t={};for(let e=0;e<n.length;e++){let i=Cs(n[e]);for(let s in i)t[s]=i[s]}return t}function vf(n){return n&&(n.isColor||n.isMatrix3||n.isMatrix4||n.isVector2||n.isVector3||n.isVector4||n.isTexture||n.isQuaternion)}function Qm(n){let t=[];for(let e=0;e<n.length;e++)t.push(n[e].clone());return t}function Zh(n){let t=n.getRenderTarget();return t===null?n.outputColorSpace:t.isXRRenderTarget===!0?t.texture.colorSpace:be.workingColorSpace}var xd={clone:Cs,merge:mn},jm=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,tg=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,zn=class extends wi{constructor(t){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=jm,this.fragmentShader=tg,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,t!==void 0&&this.setValues(t)}copy(t){return super.copy(t),this.fragmentShader=t.fragmentShader,this.vertexShader=t.vertexShader,this.uniforms=Cs(t.uniforms),this.uniformsGroups=Qm(t.uniformsGroups),this.defines=Object.assign({},t.defines),this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.fog=t.fog,this.lights=t.lights,this.clipping=t.clipping,this.extensions=Object.assign({},t.extensions),this.glslVersion=t.glslVersion,this.defaultAttributeValues=Object.assign({},t.defaultAttributeValues),this.index0AttributeName=t.index0AttributeName,this.uniformsNeedUpdate=t.uniformsNeedUpdate,this}toJSON(t){let e=super.toJSON(t);e.glslVersion=this.glslVersion,e.uniforms={};for(let s in this.uniforms){let o=this.uniforms[s].value;o&&o.isTexture?e.uniforms[s]={type:"t",value:o.toJSON(t).uuid}:o&&o.isColor?e.uniforms[s]={type:"c",value:o.getHex()}:o&&o.isVector2?e.uniforms[s]={type:"v2",value:o.toArray()}:o&&o.isVector3?e.uniforms[s]={type:"v3",value:o.toArray()}:o&&o.isVector4?e.uniforms[s]={type:"v4",value:o.toArray()}:o&&o.isMatrix3?e.uniforms[s]={type:"m3",value:o.toArray()}:o&&o.isMatrix4?e.uniforms[s]={type:"m4",value:o.toArray()}:e.uniforms[s]={value:o}}Object.keys(this.defines).length>0&&(e.defines=this.defines),e.vertexShader=this.vertexShader,e.fragmentShader=this.fragmentShader,e.lights=this.lights,e.clipping=this.clipping;let i={};for(let s in this.extensions)this.extensions[s]===!0&&(i[s]=!0);return Object.keys(i).length>0&&(e.extensions=i),e}fromJSON(t,e){if(super.fromJSON(t,e),t.uniforms!==void 0)for(let i in t.uniforms){let s=t.uniforms[i];switch(this.uniforms[i]={},s.type){case"t":this.uniforms[i].value=e[s.value]||null;break;case"c":this.uniforms[i].value=new ge().setHex(s.value);break;case"v2":this.uniforms[i].value=new wt().fromArray(s.value);break;case"v3":this.uniforms[i].value=new Y().fromArray(s.value);break;case"v4":this.uniforms[i].value=new Ge().fromArray(s.value);break;case"m3":this.uniforms[i].value=new pe().fromArray(s.value);break;case"m4":this.uniforms[i].value=new Ue().fromArray(s.value);break;default:this.uniforms[i].value=s.value}}if(t.defines!==void 0&&(this.defines=t.defines),t.vertexShader!==void 0&&(this.vertexShader=t.vertexShader),t.fragmentShader!==void 0&&(this.fragmentShader=t.fragmentShader),t.glslVersion!==void 0&&(this.glslVersion=t.glslVersion),t.extensions!==void 0)for(let i in t.extensions)this.extensions[i]=t.extensions[i];return t.lights!==void 0&&(this.lights=t.lights),t.clipping!==void 0&&(this.clipping=t.clipping),this}},Qa=class extends zn{constructor(t){super(t),this.isRawShaderMaterial=!0,this.type="RawShaderMaterial"}},oi=class extends wi{constructor(t){super(),this.isMeshStandardMaterial=!0,this.type="MeshStandardMaterial",this.defines={STANDARD:""},this.color=new ge(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new ge(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Do,this.normalScale=new wt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.defines={STANDARD:""},this.color.copy(t.color),this.roughness=t.roughness,this.metalness=t.metalness,this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.roughnessMap=t.roughnessMap,this.metalnessMap=t.metalnessMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.envMapIntensity=t.envMapIntensity,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},go=class extends oi{constructor(t){super(),this.isMeshPhysicalMaterial=!0,this.defines={STANDARD:"",PHYSICAL:""},this.type="MeshPhysicalMaterial",this.anisotropyRotation=0,this.anisotropyMap=null,this.clearcoatMap=null,this.clearcoatRoughness=0,this.clearcoatRoughnessMap=null,this.clearcoatNormalScale=new wt(1,1),this.clearcoatNormalMap=null,this.diffuseRoughnessMap=null,this.ior=1.5,Object.defineProperty(this,"reflectivity",{get:function(){return Me(2.5*(this.ior-1)/(this.ior+1),0,1)},set:function(e){this.ior=(1+.4*e)/(1-.4*e)}}),this.iridescenceMap=null,this.iridescenceIOR=1.3,this.iridescenceThicknessMinimum=100,this.iridescenceThicknessMaximum=400,this.iridescenceThicknessMap=null,this.sheenColor=new ge(0),this.sheenColorMap=null,this.sheenRoughness=1,this.sheenRoughnessMap=null,this.transmissionMap=null,this.thickness=0,this.thicknessMap=null,this.attenuationDistance=1/0,this.attenuationColor=new ge(1,1,1),this.specularIntensity=1,this.specularIntensityMap=null,this.specularColor=new ge(1,1,1),this.specularColorMap=null,this._anisotropy=0,this._clearcoat=0,this._diffuseRoughness=0,this._dispersion=0,this._iridescence=0,this._retroreflectivity=0,this._sheen=0,this._transmission=0,this.setValues(t)}get anisotropy(){return this._anisotropy}set anisotropy(t){this._anisotropy>0!=t>0&&this.version++,this._anisotropy=t}get clearcoat(){return this._clearcoat}set clearcoat(t){this._clearcoat>0!=t>0&&this.version++,this._clearcoat=t}get diffuseRoughness(){return this._diffuseRoughness}set diffuseRoughness(t){this._diffuseRoughness>0!=t>0&&this.version++,this._diffuseRoughness=t}get iridescence(){return this._iridescence}set iridescence(t){this._iridescence>0!=t>0&&this.version++,this._iridescence=t}get dispersion(){return this._dispersion}set dispersion(t){this._dispersion>0!=t>0&&this.version++,this._dispersion=t}get retroreflectivity(){return this._retroreflectivity}set retroreflectivity(t){this._retroreflectivity>0!=t>0&&this.version++,this._retroreflectivity=t}get sheen(){return this._sheen}set sheen(t){this._sheen>0!=t>0&&this.version++,this._sheen=t}get transmission(){return this._transmission}set transmission(t){this._transmission>0!=t>0&&this.version++,this._transmission=t}get iridescenceThicknessRange(){return _s('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),[this.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum]}set iridescenceThicknessRange(t){_s('MeshPhysicalMaterial: The "iridescenceThicknessRange" property has been replaced by "iridescenceThicknessMinimum" and "iridescenceThicknessMaximum".'),this.iridescenceThicknessMinimum=t[0],this.iridescenceThicknessMaximum=t[1]}copy(t){return super.copy(t),this.defines={STANDARD:"",PHYSICAL:""},this.anisotropy=t.anisotropy,this.anisotropyRotation=t.anisotropyRotation,this.anisotropyMap=t.anisotropyMap,this.clearcoat=t.clearcoat,this.clearcoatMap=t.clearcoatMap,this.clearcoatRoughness=t.clearcoatRoughness,this.clearcoatRoughnessMap=t.clearcoatRoughnessMap,this.clearcoatNormalMap=t.clearcoatNormalMap,this.clearcoatNormalScale.copy(t.clearcoatNormalScale),this.diffuseRoughness=t.diffuseRoughness,this.diffuseRoughnessMap=t.diffuseRoughnessMap,this.dispersion=t.dispersion,this.ior=t.ior,this.iridescence=t.iridescence,this.iridescenceMap=t.iridescenceMap,this.iridescenceIOR=t.iridescenceIOR,this.iridescenceThicknessMinimum=t.iridescenceThicknessMinimum,this.iridescenceThicknessMaximum=t.iridescenceThicknessMaximum,this.iridescenceThicknessMap=t.iridescenceThicknessMap,this.retroreflectivity=t.retroreflectivity,this.sheen=t.sheen,this.sheenColor.copy(t.sheenColor),this.sheenColorMap=t.sheenColorMap,this.sheenRoughness=t.sheenRoughness,this.sheenRoughnessMap=t.sheenRoughnessMap,this.transmission=t.transmission,this.transmissionMap=t.transmissionMap,this.thickness=t.thickness,this.thicknessMap=t.thicknessMap,this.attenuationDistance=t.attenuationDistance,this.attenuationColor.copy(t.attenuationColor),this.specularIntensity=t.specularIntensity,this.specularIntensityMap=t.specularIntensityMap,this.specularColor.copy(t.specularColor),this.specularColorMap=t.specularColorMap,this}};var bs=class extends wi{constructor(t){super(),this.isMeshLambertMaterial=!0,this.type="MeshLambertMaterial",this.color=new ge(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new ge(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=Do,this.normalScale=new wt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new kn,this.combine=dl,this.reflectivity=1,this.envMapIntensity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(t)}copy(t){return super.copy(t),this.color.copy(t.color),this.map=t.map,this.lightMap=t.lightMap,this.lightMapIntensity=t.lightMapIntensity,this.aoMap=t.aoMap,this.aoMapIntensity=t.aoMapIntensity,this.emissive.copy(t.emissive),this.emissiveMap=t.emissiveMap,this.emissiveIntensity=t.emissiveIntensity,this.bumpMap=t.bumpMap,this.bumpScale=t.bumpScale,this.normalMap=t.normalMap,this.normalMapType=t.normalMapType,this.normalScale.copy(t.normalScale),this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.specularMap=t.specularMap,this.alphaMap=t.alphaMap,this.envMap=t.envMap,this.envMapRotation.copy(t.envMapRotation),this.combine=t.combine,this.reflectivity=t.reflectivity,this.envMapIntensity=t.envMapIntensity,this.refractionRatio=t.refractionRatio,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this.wireframeLinecap=t.wireframeLinecap,this.wireframeLinejoin=t.wireframeLinejoin,this.flatShading=t.flatShading,this.fog=t.fog,this}},ja=class extends wi{constructor(t){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=jf,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(t)}copy(t){return super.copy(t),this.depthPacking=t.depthPacking,this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this.wireframe=t.wireframe,this.wireframeLinewidth=t.wireframeLinewidth,this}},tl=class extends wi{constructor(t){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(t)}copy(t){return super.copy(t),this.map=t.map,this.alphaMap=t.alphaMap,this.displacementMap=t.displacementMap,this.displacementScale=t.displacementScale,this.displacementBias=t.displacementBias,this}};function tr(n,t){return!n||n.constructor===t?n:typeof t.BYTES_PER_ELEMENT=="number"?new t(n):Array.prototype.slice.call(n)}function Aa(n){return n!==void 0&&n.inTangents!==void 0&&n.outTangents!==void 0}var Qi=class{constructor(t,e,i,s){this.parameterPositions=t,this._cachedIndex=0,this.resultBuffer=s!==void 0?s:new e.constructor(i),this.sampleValues=e,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(t){let e=this.parameterPositions,i=this._cachedIndex,s=e[i],r=e[i-1];n:{t:{let o;e:{i:if(!(t<s)){for(let a=i+2;;){if(s===void 0){if(t<r)break i;return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(r=s,s=e[++i],t<s)break t}o=e.length;break e}if(!(t>=r)){let a=e[1];t<a&&(i=2,r=a);for(let l=i-2;;){if(r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===l)break;if(s=r,r=e[--i-1],t>=r)break t}o=i,i=0;break e}break n}for(;i<o;){let a=i+o>>>1;t<e[a]?o=a:i=a+1}if(s=e[i],r=e[i-1],r===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(s===void 0)return i=e.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,r,s)}return this.interpolate_(i,r,t,s)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(t){let e=this.resultBuffer,i=this.sampleValues,s=this.valueSize,r=t*s;for(let o=0;o!==s;++o)e[o]=i[r+o];return e}interpolate_(){throw new Error("THREE.Interpolant: Call to abstract method.")}intervalChanged_(){}},el=class extends Qi{constructor(t,e,i,s){super(t,e,i,s),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:uh,endingEnd:uh}}intervalChanged_(t,e,i){let s=this.parameterPositions,r=t-2,o=t+1,a=s[r],l=s[o];if(a===void 0)switch(this.getSettings_().endingStart){case fh:r=t,a=2*e-i;break;case dh:r=s.length-2,a=e+s[r]-s[r+1];break;default:r=t,a=i}if(l===void 0)switch(this.getSettings_().endingEnd){case fh:o=t,l=2*i-e;break;case dh:o=1,l=i+s[1]-s[0];break;default:o=t-1,l=e}let c=(i-e)*.5,h=this.valueSize;this._weightPrev=c/(e-a),this._weightNext=c/(l-i),this._offsetPrev=r*h,this._offsetNext=o*h}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this._offsetPrev,d=this._offsetNext,u=this._weightPrev,f=this._weightNext,_=(i-e)/(s-e),b=_*_,m=b*_,g=-u*m+2*u*b-u*_,x=(1+u)*m+(-1.5-2*u)*b+(-.5+u)*_+1,M=(-1-f)*m+(1.5+f)*b+.5*_,v=f*m-f*b;for(let R=0;R!==a;++R)r[R]=g*o[h+R]+x*o[c+R]+M*o[l+R]+v*o[d+R];return r}},nl=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=(i-e)/(s-e),d=1-h;for(let u=0;u!==a;++u)r[u]=o[c+u]*d+o[l+u]*h;return r}},il=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t){return this.copySampleValue_(t-1)}},sl=class extends Qi{interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=t*a,c=l-a,h=this.inTangents,d=this.outTangents;if(!h||!d){let _=(i-e)/(s-e),b=1-_;for(let m=0;m!==a;++m)r[m]=o[c+m]*b+o[l+m]*_;return r}let u=a*2,f=t-1;for(let _=0;_!==a;++_){let b=o[c+_],m=o[l+_],g=f*u+_*2,x=d[g],M=d[g+1],v=t*u+_*2,R=h[v],w=h[v+1],p=ng(i,e,x,R,s);r[_]=yd(p,b,M,w,m)}return r}};function yd(n,t,e,i,s){let r=1-n;return r*r*r*t+3*r*r*n*e+3*r*n*n*i+n*n*n*s}function eg(n,t,e,i,s){let r=1-n;return 3*r*r*(e-t)+6*r*n*(i-e)+3*n*n*(s-i)}function ng(n,t,e,i,s){let r=(n-t)/(s-t);for(let o=0;o<8;o++){let a=yd(r,t,e,i,s)-n;if(Math.abs(a)<1e-10)break;let l=eg(r,t,e,i,s);if(Math.abs(l)<1e-10)break;r=Math.max(0,Math.min(1,r-a/l))}return r}var Cn=class{constructor(t,e,i,s){if(t===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(e===void 0||e.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+t);this.name=t,this.times=tr(e,this.TimeBufferType),this.values=tr(i,this.ValueBufferType),this.setInterpolation(s||this.DefaultInterpolation)}static toJSON(t){let e=t.constructor,i;if(e.toJSON!==this.toJSON)i=e.toJSON(t);else{i={name:t.name,times:tr(t.times,Array),values:tr(t.values,Array)};let s=t.getInterpolation();s!==t.DefaultInterpolation&&(i.interpolation=s),Aa(t.settings)&&(i.settings={inTangents:tr(t.settings.inTangents,Array),outTangents:tr(t.settings.outTangents,Array)})}return i.type=t.ValueTypeName,i}InterpolantFactoryMethodDiscrete(t){return new il(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodLinear(t){return new nl(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodSmooth(t){return new el(this.times,this.values,this.getValueSize(),t)}InterpolantFactoryMethodBezier(t){let e=new sl(this.times,this.values,this.getValueSize(),t);return this.settings&&(e.inTangents=this.settings.inTangents,e.outTangents=this.settings.outTangents),e}setInterpolation(t){let e;switch(t){case Vr:e=this.InterpolantFactoryMethodDiscrete;break;case za:e=this.InterpolantFactoryMethodLinear;break;case Pa:e=this.InterpolantFactoryMethodSmooth;break;case hh:e=this.InterpolantFactoryMethodBezier;break}if(e===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(t!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return oe("KeyframeTrack:",i),this}return this.createInterpolant=e,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return Vr;case this.InterpolantFactoryMethodLinear:return za;case this.InterpolantFactoryMethodSmooth:return Pa;case this.InterpolantFactoryMethodBezier:return hh}}getValueSize(){return this.values.length/this.times.length}shift(t){if(t!==0){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]+=t;Aa(this.settings)&&(Mf(this.settings.inTangents,t),Mf(this.settings.outTangents,t))}return this}scale(t){if(t!==1){let e=this.times;for(let i=0,s=e.length;i!==s;++i)e[i]*=t;Aa(this.settings)&&(Sf(this.settings.inTangents,t),Sf(this.settings.outTangents,t))}return this}trim(t,e){let i=this.times,s=i.length,r=0,o=s-1;for(;r!==s&&i[r]<t;)++r;for(;o!==-1&&i[o]>e;)--o;if(++o,r!==0||o!==s){r>=o&&(o=Math.max(o,1),r=o-1);let a=this.getValueSize();this.times=i.slice(r,o),this.values=this.values.slice(r*a,o*a)}return this}validate(){let t=!0,e=this.getValueSize();e-Math.floor(e)!==0&&(le("KeyframeTrack: Invalid value size in track.",this),t=!1);let i=this.times,s=this.values,r=i.length;r===0&&(le("KeyframeTrack: Track is empty.",this),t=!1);let o=null;for(let a=0;a!==r;a++){let l=i[a];if(typeof l=="number"&&isNaN(l)){le("KeyframeTrack: Time is not a valid number.",this,a,l),t=!1;break}if(o!==null&&o>l){le("KeyframeTrack: Out of order keys.",this,a,l,o),t=!1;break}o=l}if(s!==void 0&&nm(s))for(let a=0,l=s.length;a!==l;++a){let c=s[a];if(isNaN(c)){le("KeyframeTrack: Value is not a valid number.",this,a,c),t=!1;break}}return t}optimize(){let t=this.times.slice(),e=this.values.slice(),i=this.getValueSize(),s=this.getInterpolation()===Pa,r=t.length-1,o=1;for(let a=1;a<r;++a){let l=!1,c=t[a],h=t[a+1];if(c!==h&&(a!==1||c!==t[0]))if(s)l=!0;else{let d=a*i,u=d-i,f=d+i;for(let _=0;_!==i;++_){let b=e[d+_];if(b!==e[u+_]||b!==e[f+_]){l=!0;break}}}if(l){if(a!==o){t[o]=t[a];let d=a*i,u=o*i;for(let f=0;f!==i;++f)e[u+f]=e[d+f]}++o}}if(r>0){t[o]=t[r];for(let a=r*i,l=o*i,c=0;c!==i;++c)e[l+c]=e[a+c];++o}return o!==t.length?(this.times=t.slice(0,o),this.values=e.slice(0,o*i)):(this.times=t,this.values=e),this}clone(){let t=this.times.slice(),e=this.values.slice(),i=this.constructor,s=new i(this.name,t,e);return s.createInterpolant=this.createInterpolant,Aa(this.settings)&&(s.settings={inTangents:this.settings.inTangents.slice(),outTangents:this.settings.outTangents.slice()}),s}};function Mf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]+=t}function Sf(n,t){for(let e=0,i=n.length;e!==i;e+=2)n[e]*=t}Cn.prototype.ValueTypeName="";Cn.prototype.TimeBufferType=Float32Array;Cn.prototype.ValueBufferType=Float32Array;Cn.prototype.DefaultInterpolation=za;var ji=class extends Cn{constructor(t,e,i){super(t,e,i)}};ji.prototype.ValueTypeName="bool";ji.prototype.ValueBufferType=Array;ji.prototype.DefaultInterpolation=Vr;ji.prototype.InterpolantFactoryMethodLinear=void 0;ji.prototype.InterpolantFactoryMethodSmooth=void 0;var rl=class extends Cn{constructor(t,e,i,s){super(t,e,i,s)}};rl.prototype.ValueTypeName="color";var ol=class extends Cn{constructor(t,e,i,s){super(t,e,i,s)}};ol.prototype.ValueTypeName="number";var al=class extends Qi{constructor(t,e,i,s){super(t,e,i,s)}interpolate_(t,e,i,s){let r=this.resultBuffer,o=this.sampleValues,a=this.valueSize,l=(i-e)/(s-e),c=t*a;for(let h=c+a;c!==h;c+=4)yn.slerpFlat(r,0,o,c-a,o,c,l);return r}},_o=class extends Cn{constructor(t,e,i,s){super(t,e,i,s)}InterpolantFactoryMethodLinear(t){return new al(this.times,this.values,this.getValueSize(),t)}};_o.prototype.ValueTypeName="quaternion";_o.prototype.InterpolantFactoryMethodSmooth=void 0;var ts=class extends Cn{constructor(t,e,i){super(t,e,i)}};ts.prototype.ValueTypeName="string";ts.prototype.ValueBufferType=Array;ts.prototype.DefaultInterpolation=Vr;ts.prototype.InterpolantFactoryMethodLinear=void 0;ts.prototype.InterpolantFactoryMethodSmooth=void 0;var ll=class extends Cn{constructor(t,e,i,s){super(t,e,i,s)}};ll.prototype.ValueTypeName="vector";var cl=class{constructor(t,e,i){let s=this,r=!1,o=0,a=0,l,c=[];this.onStart=void 0,this.onLoad=t,this.onProgress=e,this.onError=i,this._abortController=null,this.itemStart=function(h){a++,r===!1&&s.onStart!==void 0&&s.onStart(h,o,a),r=!0},this.itemEnd=function(h){o++,s.onProgress!==void 0&&s.onProgress(h,o,a),o===a&&(r=!1,s.onLoad!==void 0&&s.onLoad())},this.itemError=function(h){s.onError!==void 0&&s.onError(h)},this.resolveURL=function(h){return h=h.normalize("NFC"),l?l(h):h},this.setURLModifier=function(h){return l=h,this},this.addHandler=function(h,d){return c.push(h,d),this},this.removeHandler=function(h){let d=c.indexOf(h);return d!==-1&&c.splice(d,2),this},this.getHandler=function(h){for(let d=0,u=c.length;d<u;d+=2){let f=c[d],_=c[d+1];if(f.global&&(f.lastIndex=0),f.test(h))return _}return null},this.abort=function(){return this.abortController.abort(),this._abortController=null,this}}get abortController(){return this._abortController||(this._abortController=new AbortController),this._abortController}},vd=new cl,hl=class{constructor(t){this.manager=t!==void 0?t:vd,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={},this.priority="auto",this.cache="default",typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}load(){}loadAsync(t,e){let i=this;return new Promise(function(s,r){i.load(t,s,e,r)})}parse(){}setCrossOrigin(t){return this.crossOrigin=t,this}setWithCredentials(t){return this.withCredentials=t,this}setPath(t){return this.path=t,this}setResourcePath(t){return this.resourcePath=t,this}setRequestHeader(t){return this.requestHeader=t,this}setPriority(t){return this.priority=t,this}setCache(t){return this.cache=t,this}abort(){return this}};hl.DEFAULT_MATERIAL_NAME="__DEFAULT";var xo=class extends Qe{static registerNode(t){this.prototype._lightNode=t}constructor(t,e=1){super(),this.isLight=!0,this.type="Light",this.color=new ge(t),this.intensity=e}copy(t,e){return super.copy(t,e),this.color.copy(t.color),this.intensity=t.intensity,this}toJSON(t){let e=super.toJSON(t);return e.object.color=this.color.getHex(),e.object.intensity=this.intensity,e}};var ch=new Ue,bf=new Y,wf=new Y,yo=class{constructor(t){this.camera=t,this.intensity=1,this.bias=0,this.biasNode=null,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new wt(512,512),this.mapType=Mn,this.map=null,this.mapPass=null,this.matrix=new Ue,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new Zi,this._frameExtents=new wt(1,1),this._viewportCount=1,this._viewports=[new Ge(0,0,1,1)]}getViewportCount(){return this._viewportCount}getCamera(){return this.camera}getFrustum(){return this._frustum}updateMatrices(t){let e=this.camera;bf.setFromMatrixPosition(t.matrixWorld),e.position.copy(bf),wf.setFromMatrixPosition(t.target.matrixWorld),e.lookAt(wf),e.updateMatrixWorld(),this._updateMatrix(e,this.matrix,this._frustum)}_updateMatrix(t,e,i,s){ch.multiplyMatrices(t.projectionMatrix,t.matrixWorldInverse),i.setFromProjectionMatrix(ch,t.coordinateSystem,t.reversedDepth);let r=this._frameExtents,o=s?s.z/r.x:1,a=s?s.w/r.y:1,l=s?s.x/r.x:0,c=s?s.y/r.y:0;t.coordinateSystem===or||t.reversedDepth?e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,1,0,0,0,0,1):e.set(.5*o,0,0,.5*o+l,0,.5*a,0,.5*a+c,0,0,.5,.5,0,0,0,1),e.multiply(ch)}getViewport(t){return this._viewports[t]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(t){return this.camera=t.camera.clone(),this.intensity=t.intensity,this.bias=t.bias,this.radius=t.radius,this.autoUpdate=t.autoUpdate,this.needsUpdate=t.needsUpdate,this.normalBias=t.normalBias,this.blurSamples=t.blurSamples,this.mapSize.copy(t.mapSize),this.mapType=t.mapType,this.biasNode=t.biasNode,this}clone(){return new this.constructor().copy(this)}toJSON(){let t={};return t.intensity=this.intensity,t.bias=this.bias,t.normalBias=this.normalBias,t.radius=this.radius,t.blurSamples=this.blurSamples,t.mapSize=this.mapSize.toArray(),t.mapType=this.mapType,t.camera=this.camera.toJSON(!1).object,delete t.camera.matrix,t}},Ra=new Y,Ca=new yn,ei=new Y,vo=class extends Qe{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new Ue,this.projectionMatrix=new Ue,this.projectionMatrixInverse=new Ue,this.coordinateSystem=Bn,this._reversedDepth=!1}get reversedDepth(){return this._reversedDepth}copy(t,e){return super.copy(t,e),this.matrixWorldInverse.copy(t.matrixWorldInverse),this.projectionMatrix.copy(t.projectionMatrix),this.projectionMatrixInverse.copy(t.projectionMatrixInverse),this.coordinateSystem=t.coordinateSystem,this}getWorldDirection(t){return super.getWorldDirection(t).negate()}updateMatrixWorld(t){super.updateMatrixWorld(t),this.matrixWorld.decompose(Ra,Ca,ei),ei.x===1&&ei.y===1&&ei.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ra,Ca,ei.set(1,1,1)).invert()}updateWorldMatrix(t,e,i=!1){super.updateWorldMatrix(t,e,i),this.matrixWorld.decompose(Ra,Ca,ei),ei.x===1&&ei.y===1&&ei.z===1?this.matrixWorldInverse.copy(this.matrixWorld).invert():this.matrixWorldInverse.compose(Ra,Ca,ei.set(1,1,1)).invert()}clone(){return new this.constructor().copy(this)}},Xi=new Y,Tf=new wt,Ef=new wt,dn=class extends vo{constructor(t=50,e=1,i=.1,s=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=t,this.zoom=1,this.near=i,this.far=s,this.focus=10,this.aspect=e,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.fov=t.fov,this.zoom=t.zoom,this.near=t.near,this.far=t.far,this.focus=t.focus,this.aspect=t.aspect,this.view=t.view===null?null:Object.assign({},t.view),this.filmGauge=t.filmGauge,this.filmOffset=t.filmOffset,this}setFocalLength(t){let e=.5*this.getFilmHeight()/t;this.fov=Ha*2*Math.atan(e),this.updateProjectionMatrix()}getFocalLength(){let t=Math.tan(kc*.5*this.fov);return .5*this.getFilmHeight()/t}getEffectiveFOV(){return Ha*2*Math.atan(Math.tan(kc*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(t,e,i){Xi.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),e.set(Xi.x,Xi.y).multiplyScalar(-t/Xi.z),Xi.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(Xi.x,Xi.y).multiplyScalar(-t/Xi.z)}getViewSize(t,e){return this.getViewBounds(t,Tf,Ef),e.subVectors(Ef,Tf)}setViewOffset(t,e,i,s,r,o){this.aspect=t/e,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=this.near,e=t*Math.tan(kc*.5*this.fov)/this.zoom,i=2*e,s=this.aspect*i,r=-.5*s,o=this.view;if(this.view!==null&&this.view.enabled){let l=o.fullWidth,c=o.fullHeight;r+=o.offsetX*s/l,e-=o.offsetY*i/c,s*=o.width/l,i*=o.height/c}let a=this.filmOffset;a!==0&&(r+=t*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(r,r+s,e,e-i,t,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.fov=this.fov,e.object.zoom=this.zoom,e.object.near=this.near,e.object.far=this.far,e.object.focus=this.focus,e.object.aspect=this.aspect,this.view!==null&&(e.object.view=Object.assign({},this.view)),e.object.filmGauge=this.filmGauge,e.object.filmOffset=this.filmOffset,e}};var xh=class extends yo{constructor(){super(new dn(90,1,.5,500)),this.isPointLightShadow=!0}},Mo=class extends xo{constructor(t,e,i=0,s=2){super(t,e),this.isPointLight=!0,this.type="PointLight",this.distance=i,this.decay=s,this.shadow=new xh}get power(){return this.intensity*4*Math.PI}set power(t){this.intensity=t/(4*Math.PI)}dispose(){super.dispose(),this.shadow.dispose()}copy(t,e){return super.copy(t,e),this.distance=t.distance,this.decay=t.decay,this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.distance=this.distance,e.object.decay=this.decay,e.object.shadow=this.shadow.toJSON(),e}},ws=class extends vo{constructor(t=-1,e=1,i=1,s=-1,r=.1,o=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=t,this.right=e,this.top=i,this.bottom=s,this.near=r,this.far=o,this.updateProjectionMatrix()}copy(t,e){return super.copy(t,e),this.left=t.left,this.right=t.right,this.top=t.top,this.bottom=t.bottom,this.near=t.near,this.far=t.far,this.zoom=t.zoom,this.view=t.view===null?null:Object.assign({},t.view),this}setViewOffset(t,e,i,s,r,o){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=t,this.view.fullHeight=e,this.view.offsetX=i,this.view.offsetY=s,this.view.width=r,this.view.height=o,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let t=(this.right-this.left)/(2*this.zoom),e=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,s=(this.top+this.bottom)/2,r=i-t,o=i+t,a=s+e,l=s-e;if(this.view!==null&&this.view.enabled){let c=(this.right-this.left)/this.view.fullWidth/this.zoom,h=(this.top-this.bottom)/this.view.fullHeight/this.zoom;r+=c*this.view.offsetX,o=r+c*this.view.width,a-=h*this.view.offsetY,l=a-h*this.view.height}this.projectionMatrix.makeOrthographic(r,o,a,l,this.near,this.far,this.coordinateSystem,this.reversedDepth),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(t){let e=super.toJSON(t);return e.object.zoom=this.zoom,e.object.left=this.left,e.object.right=this.right,e.object.top=this.top,e.object.bottom=this.bottom,e.object.near=this.near,e.object.far=this.far,this.view!==null&&(e.object.view=Object.assign({},this.view)),e}},yh=class extends yo{constructor(){super(new ws(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},So=class extends xo{constructor(t,e){super(t,e),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(Qe.DEFAULT_UP),this.updateMatrix(),this.target=new Qe,this.shadow=new yh}dispose(){super.dispose(),this.shadow.dispose()}copy(t){return super.copy(t),this.target=t.target.clone(),this.shadow=t.shadow.clone(),this}toJSON(t){let e=super.toJSON(t);return e.object.shadow=this.shadow.toJSON(),e.object.target=this.target.uuid,e}};var er=-90,nr=1,fr=class extends Qe{constructor(t,e,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let s=new dn(er,nr,t,e);s.layers=this.layers,this.add(s);let r=new dn(er,nr,t,e);r.layers=this.layers,this.add(r);let o=new dn(er,nr,t,e);o.layers=this.layers,this.add(o);let a=new dn(er,nr,t,e);a.layers=this.layers,this.add(a);let l=new dn(er,nr,t,e);l.layers=this.layers,this.add(l);let c=new dn(er,nr,t,e);c.layers=this.layers,this.add(c)}updateCoordinateSystem(){let t=this.coordinateSystem,e=this.children.concat(),[i,s,r,o,a,l]=e;for(let c of e)this.remove(c);if(t===Bn)i.up.set(0,1,0),i.lookAt(1,0,0),s.up.set(0,1,0),s.lookAt(-1,0,0),r.up.set(0,0,-1),r.lookAt(0,1,0),o.up.set(0,0,1),o.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),l.up.set(0,1,0),l.lookAt(0,0,-1);else if(t===or)i.up.set(0,-1,0),i.lookAt(-1,0,0),s.up.set(0,-1,0),s.lookAt(1,0,0),r.up.set(0,0,1),r.lookAt(0,1,0),o.up.set(0,0,-1),o.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),l.up.set(0,-1,0),l.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+t);for(let c of e)this.add(c),c.updateMatrixWorld()}update(t,e){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:s}=this;this.coordinateSystem!==t.coordinateSystem&&(this.coordinateSystem=t.coordinateSystem,this.updateCoordinateSystem());let[r,o,a,l,c,h]=this.children,d=t.getRenderTarget(),u=t.getActiveCubeFace(),f=t.getActiveMipmapLevel(),_=t.xr.enabled;t.xr.enabled=!1;let b=i.texture.mipmapsAutoUpdate;i.texture.mipmapsAutoUpdate=!1;let m=!1;t.isWebGLRenderer===!0?m=t.state.buffers.depth.getReversed():m=t.reversedDepthBuffer,t.setRenderTarget(i,0,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,r),t.setRenderTarget(i,1,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,o),t.setRenderTarget(i,2,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,a),t.setRenderTarget(i,3,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,l),t.setRenderTarget(i,4,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,c),i.texture.mipmapsAutoUpdate=b,t.setRenderTarget(i,5,s),m&&t.autoClear===!1&&t.clearDepth(),t.render(e,h),t.setRenderTarget(d,u,f),t.xr.enabled=_,i.texture.needsPMREMUpdate=!0}},ul=class extends dn{constructor(t=[]){super(),this.isArrayCamera=!0,this.isMultiViewCamera=!1,this.cameras=t,this.perCameraFrustumCulled=!1}};var Jh="\\[\\]\\.:\\/",ig=new RegExp("["+Jh+"]","g"),Kh="[^"+Jh+"]",sg="[^"+Jh.replace("\\.","")+"]",rg=/((?:WC+[\/:])*)/.source.replace("WC",Kh),og=/(WCOD+)?/.source.replace("WCOD",sg),ag=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",Kh),lg=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",Kh),cg=new RegExp("^"+rg+og+ag+lg+"$"),hg=["material","materials","bones","map"],vh=class{constructor(t,e,i){let s=i||ke.parseTrackName(e);this._targetGroup=t,this._bindings=t.subscribe_(e,s)}getValue(t,e){this.bind();let i=this._targetGroup.nCachedObjects_,s=this._bindings[i];s!==void 0&&s.getValue(t,e)}setValue(t,e){let i=this._bindings;for(let s=this._targetGroup.nCachedObjects_,r=i.length;s!==r;++s)i[s].setValue(t,e)}bind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].bind()}unbind(){let t=this._bindings;for(let e=this._targetGroup.nCachedObjects_,i=t.length;e!==i;++e)t[e].unbind()}},ke=class n{constructor(t,e,i){this.path=e,this.parsedPath=i||n.parseTrackName(e),this.node=n.findNode(t,this.parsedPath.nodeName),this.rootNode=t,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(t,e,i){return t&&t.isAnimationObjectGroup?new n.Composite(t,e,i):new n(t,e,i)}static sanitizeNodeName(t){return t.replace(/\s/g,"_").replace(ig,"")}static parseTrackName(t){let e=cg.exec(t);if(e===null)throw new Error("THREE.PropertyBinding: Cannot parse trackName: "+t);let i={nodeName:e[2],objectName:e[3],objectIndex:e[4],propertyName:e[5],propertyIndex:e[6]},s=i.nodeName&&i.nodeName.lastIndexOf(".");if(s!==void 0&&s!==-1){let r=i.nodeName.substring(s+1);hg.indexOf(r)!==-1&&(i.nodeName=i.nodeName.substring(0,s),i.objectName=r)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("THREE.PropertyBinding: can not parse propertyName from trackName: "+t);return i}static findNode(t,e){if(e===void 0||e===""||e==="."||e===-1||e===t.name||e===t.uuid)return t;if(t.skeleton){let i=t.skeleton.getBoneByName(e);if(i!==void 0)return i}if(t.children){let i=function(r){for(let o=0;o<r.length;o++){let a=r[o];if(a.name===e||a.uuid===e)return a;let l=i(a.children);if(l)return l}return null},s=i(t.children);if(s)return s}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(t,e){t[e]=this.targetObject[this.propertyName]}_getValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)t[e++]=i[s]}_getValue_arrayElement(t,e){t[e]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(t,e){this.resolvedProperty.toArray(t,e)}_setValue_direct(t,e){this.targetObject[this.propertyName]=t[e]}_setValue_direct_setNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(t,e){this.targetObject[this.propertyName]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++]}_setValue_array_setNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(t,e){let i=this.resolvedProperty;for(let s=0,r=i.length;s!==r;++s)i[s]=t[e++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(t,e){this.resolvedProperty[this.propertyIndex]=t[e]}_setValue_arrayElement_setNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty[this.propertyIndex]=t[e],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(t,e){this.resolvedProperty.fromArray(t,e)}_setValue_fromArray_setNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(t,e){this.resolvedProperty.fromArray(t,e),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(t,e){this.bind(),this.getValue(t,e)}_setValue_unbound(t,e){this.bind(),this.setValue(t,e)}bind(){let t=this.node,e=this.parsedPath,i=e.objectName,s=e.propertyName,r=e.propertyIndex;if(t||(t=n.findNode(this.rootNode,e.nodeName),this.node=t),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!t){oe("PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let c=e.objectIndex;switch(i){case"materials":if(!t.material){le("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.materials){le("PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}t=t.material.materials;break;case"bones":if(!t.skeleton){le("PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}t=t.skeleton.bones;for(let h=0;h<t.length;h++)if(t[h].name===c){c=h;break}break;case"map":if("map"in t){t=t.map;break}if(!t.material){le("PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!t.material.map){le("PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}t=t.material.map;break;default:if(t[i]===void 0){le("PropertyBinding: Can not bind to objectName of node undefined.",this);return}t=t[i]}if(c!==void 0){if(t[c]===void 0){le("PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,t);return}t=t[c]}}let o=t[s];if(o===void 0){let c=e.nodeName;le("PropertyBinding: Trying to update property for track: "+c+"."+s+" but it wasn't found.",t);return}let a=this.Versioning.None;this.targetObject=t,t.isMaterial===!0?a=this.Versioning.NeedsUpdate:t.isObject3D===!0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let l=this.BindingType.Direct;if(r!==void 0){if(s==="morphTargetInfluences"){if(!t.geometry){le("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!t.geometry.morphAttributes){le("PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}t.morphTargetDictionary[r]!==void 0&&(r=t.morphTargetDictionary[r])}l=this.BindingType.ArrayElement,this.resolvedProperty=o,this.propertyIndex=r}else o.fromArray!==void 0&&o.toArray!==void 0?(l=this.BindingType.HasFromToArray,this.resolvedProperty=o):Array.isArray(o)?(l=this.BindingType.EntireArray,this.resolvedProperty=o):this.propertyName=s;this.getValue=this.GetterByBindingType[l],this.setValue=this.SetterByBindingTypeAndVersioning[l][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};ke.Composite=vh;ke.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};ke.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};ke.prototype.GetterByBindingType=[ke.prototype._getValue_direct,ke.prototype._getValue_array,ke.prototype._getValue_arrayElement,ke.prototype._getValue_toArray];ke.prototype.SetterByBindingTypeAndVersioning=[[ke.prototype._setValue_direct,ke.prototype._setValue_direct_setNeedsUpdate,ke.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_array,ke.prototype._setValue_array_setNeedsUpdate,ke.prototype._setValue_array_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_arrayElement,ke.prototype._setValue_arrayElement_setNeedsUpdate,ke.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[ke.prototype._setValue_fromArray,ke.prototype._setValue_fromArray_setNeedsUpdate,ke.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var Xv=new Float32Array(1);var Af=new Ue,bo=class{constructor(t,e,i=0,s=1/0){this.ray=new Jr(t,e),this.near=i,this.far=s,this.camera=null,this.layers=new lr,this.params={Mesh:{},Line:{threshold:1},LOD:{},Points:{threshold:1},Sprite:{}}}set(t,e){this.ray.set(t,e)}setFromCamera(t,e){e.isPerspectiveCamera?(this.ray.origin.setFromMatrixPosition(e.matrixWorld),this.ray.direction.set(t.x,t.y,.5).unproject(e).sub(this.ray.origin).normalize(),this.camera=e):e.isOrthographicCamera?(this.ray.origin.set(t.x,t.y,e.projectionMatrix.elements[14]).unproject(e),this.ray.direction.set(0,0,-1).transformDirection(e.matrixWorld),this.camera=e):le("Raycaster: Unsupported camera type: "+e.type)}setFromXRController(t){return Af.identity().extractRotation(t.matrixWorld),this.ray.origin.setFromMatrixPosition(t.matrixWorld),this.ray.direction.set(0,0,-1).applyMatrix4(Af),this}intersectObject(t,e=!0,i=[]){return Mh(t,this,i,e),i.sort(Rf),i}intersectObjects(t,e=!0,i=[]){for(let s=0,r=t.length;s<r;s++)Mh(t[s],this,i,e);return i.sort(Rf),i}};function Rf(n,t){return n.distance-t.distance}function Mh(n,t,e,i){let s=!0;if(n.layers.test(t.layers)&&n.raycast(t,e)===!1&&(s=!1),s===!0&&i===!0){let r=n.children;for(let o=0,a=r.length;o<a;o++)Mh(r[o],t,e,!0)}}var iu=class iu{constructor(t,e,i,s){this.elements=[1,0,0,1],t!==void 0&&this.set(t,e,i,s)}identity(){return this.set(1,0,0,1),this}fromArray(t,e=0){for(let i=0;i<4;i++)this.elements[i]=t[i+e];return this}set(t,e,i,s){let r=this.elements;return r[0]=t,r[2]=e,r[1]=i,r[3]=s,this}};iu.prototype.isMatrix2=!0;var Sh=iu;function Qh(n,t,e,i){let s=ug(i);switch(e){case zh:return n*t;case vl:return n*t/s.components*s.byteLength;case Ml:return n*t/s.components*s.byteLength;case ns:return n*t*2/s.components*s.byteLength;case Sl:return n*t*2/s.components*s.byteLength;case Hh:return n*t*3/s.components*s.byteLength;case Jn:return n*t*4/s.components*s.byteLength;case bl:return n*t*4/s.components*s.byteLength;case Ao:case Ro:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case Co:case Po:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Tl:case Al:return Math.max(n,16)*Math.max(t,8)/4;case wl:case El:return Math.max(n,8)*Math.max(t,8)/2;case Rl:case Cl:case Il:case Ll:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*8;case Pl:case Io:case Dl:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Nl:return Math.floor((n+3)/4)*Math.floor((t+3)/4)*16;case Ul:return Math.floor((n+4)/5)*Math.floor((t+3)/4)*16;case Fl:return Math.floor((n+4)/5)*Math.floor((t+4)/5)*16;case Ol:return Math.floor((n+5)/6)*Math.floor((t+4)/5)*16;case Bl:return Math.floor((n+5)/6)*Math.floor((t+5)/6)*16;case kl:return Math.floor((n+7)/8)*Math.floor((t+4)/5)*16;case zl:return Math.floor((n+7)/8)*Math.floor((t+5)/6)*16;case Hl:return Math.floor((n+7)/8)*Math.floor((t+7)/8)*16;case Gl:return Math.floor((n+9)/10)*Math.floor((t+4)/5)*16;case Vl:return Math.floor((n+9)/10)*Math.floor((t+5)/6)*16;case Wl:return Math.floor((n+9)/10)*Math.floor((t+7)/8)*16;case Xl:return Math.floor((n+9)/10)*Math.floor((t+9)/10)*16;case ql:return Math.floor((n+11)/12)*Math.floor((t+9)/10)*16;case Yl:return Math.floor((n+11)/12)*Math.floor((t+11)/12)*16;case $l:case Zl:case Jl:return Math.ceil(n/4)*Math.ceil(t/4)*16;case Kl:case Ql:return Math.ceil(n/4)*Math.ceil(t/4)*8;case Lo:case jl:return Math.ceil(n/4)*Math.ceil(t/4)*16}throw new Error(`Unable to determine texture byte length for ${e} format.`)}function ug(n){switch(n){case Mn:case Fh:return{byteLength:1,components:1};case gr:case Oh:case Zn:return{byteLength:2,components:1};case xl:case yl:return{byteLength:2,components:4};case $n:case _l:case Hn:return{byteLength:4,components:1};case Bh:case kh:return{byteLength:4,components:3}}throw new Error(`THREE.TextureUtils: Unknown texture type ${n}.`)}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"187"}}));typeof window<"u"&&(window.__THREE__?oe("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="187");function Gd(){let n=null,t=!1,e=null,i=null;function s(r,o){i=n.requestAnimationFrame(s),e(r,o)}return{start:function(){t!==!0&&e!==null&&n!==null&&(i=n.requestAnimationFrame(s),t=!0)},stop:function(){n!==null&&n.cancelAnimationFrame(i),t=!1},setAnimationLoop:function(r){e=r},setContext:function(r){n=r}}}function dg(n){let t=new WeakMap;function e(a,l){let c=a.array,h=a.usage,d=c.byteLength,u=n.createBuffer();n.bindBuffer(l,u),n.bufferData(l,c,h),a.onUploadCallback();let f;if(c instanceof Float32Array)f=n.FLOAT;else if(typeof Float16Array<"u"&&c instanceof Float16Array)f=n.HALF_FLOAT;else if(c instanceof Uint16Array)a.isFloat16BufferAttribute?f=n.HALF_FLOAT:f=n.UNSIGNED_SHORT;else if(c instanceof Int16Array)f=n.SHORT;else if(c instanceof Uint32Array)f=n.UNSIGNED_INT;else if(c instanceof Int32Array)f=n.INT;else if(c instanceof Int8Array)f=n.BYTE;else if(c instanceof Uint8Array)f=n.UNSIGNED_BYTE;else if(c instanceof Uint8ClampedArray)f=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+c);return{buffer:u,type:f,bytesPerElement:c.BYTES_PER_ELEMENT,version:a.version,size:d}}function i(a,l,c){let h=l.array,d=l.updateRanges;if(n.bindBuffer(c,a),d.length===0)n.bufferSubData(c,0,h);else{d.sort((f,_)=>f.start-_.start);let u=0;for(let f=1;f<d.length;f++){let _=d[u],b=d[f];b.start<=_.start+_.count+1?_.count=Math.max(_.count,b.start+b.count-_.start):(++u,d[u]=b)}d.length=u+1;for(let f=0,_=d.length;f<_;f++){let b=d[f];n.bufferSubData(c,b.start*h.BYTES_PER_ELEMENT,h,b.start,b.count)}l.clearUpdateRanges()}l.onUploadCallback()}function s(a){return a.isInterleavedBufferAttribute&&(a=a.data),t.get(a)}function r(a){a.isInterleavedBufferAttribute&&(a=a.data);let l=t.get(a);l&&(n.deleteBuffer(l.buffer),t.delete(a))}function o(a,l){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let h=t.get(a);(!h||h.version<a.version)&&t.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let c=t.get(a);if(c===void 0)t.set(a,e(a,l));else if(c.version<a.version){if(c.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(c.buffer,a,l),c.version=a.version}}return{get:s,remove:r,update:o}}var pg=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,mg=`#ifdef USE_ALPHAHASH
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
#endif`,gg=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,_g=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,xg=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,yg=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,vg=`#ifdef USE_AOMAP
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
#endif`,Mg=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,Sg=`#ifdef USE_BATCHING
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
#endif`,bg=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,wg=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,Tg=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,Eg=`float G_BlinnPhong_Implicit( ) {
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
} // validated`,Ag=`#ifdef USE_IRIDESCENCE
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
#endif`,Rg=`#ifdef USE_BUMPMAP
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
#endif`,Cg=`#if NUM_CLIPPING_PLANES > 0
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
#endif`,Pg=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,Ig=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,Lg=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,Dg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#endif`,Ng=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#endif`,Ug=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec4 vColor;
#endif`,Fg=`#if defined( USE_COLOR ) || defined( USE_COLOR_ALPHA ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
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
#endif`,Og=`#define PI 3.141592653589793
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
} // validated`,Bg=`vec3 transformedNormal = objectNormal;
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
#endif`,kg=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,zg=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,Hg=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	#ifdef DECODE_VIDEO_TEXTURE_EMISSIVE
		emissiveColor = sRGBTransferEOTF( emissiveColor );
	#endif
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,Gg=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,Vg="gl_FragColor = linearToOutputTexel( gl_FragColor );",Wg=`vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferEOTF( in vec4 value ) {
	return vec4( mix( pow( value.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), value.rgb * 0.0773993808, vec3( lessThanEqual( value.rgb, vec3( 0.04045 ) ) ) ), value.a );
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,Xg=`#ifdef USE_ENVMAP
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
#endif`,qg=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform mat3 envMapRotation;
	uniform samplerCube envMap;
	#ifdef ENVMAP_TYPE_PMREM
		float roughnessToMip( const in float roughness ) {
			float r = clamp( roughness, 0.0, 1.0 );
			return ENVMAP_MAX_LOD * r * ( 2.0 - r );
		}
	#endif
#endif`,Yg=`#ifdef USE_ENVMAP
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
#endif`,$g=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,Zg=`#ifdef USE_ENVMAP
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
#endif`,Jg=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,Kg=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,Qg=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,jg=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,t0=`#ifdef USE_GRADIENTMAP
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
}`,e0=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,n0=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,i0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,s0=`uniform bool receiveShadow;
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
#include <lightprobes_pars_fragment>`,r0=`#ifdef USE_ENVMAP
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
#endif`,o0=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,a0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,l0=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,c0=`varying vec3 vViewPosition;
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
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,h0=`PhysicalMaterial material;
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
#endif`,u0=`uniform sampler2D dfgLUT;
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
}`,f0=`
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
#endif`,d0=`#if defined( RE_IndirectDiffuse )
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
#endif`,p0=`#if defined( RE_IndirectDiffuse )
	#if defined( LAMBERT ) || defined( PHONG )
		irradiance += iblIrradiance;
	#endif
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,m0=`#if NUM_LIGHT_PROBE_GRIDS > 0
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
#endif`,g0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,_0=`#if defined( USE_LOGARITHMIC_DEPTH_BUFFER )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,x0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,y0=`#ifdef USE_LOGARITHMIC_DEPTH_BUFFER
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,v0=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = sRGBTransferEOTF( sampledDiffuseColor );
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,M0=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,S0=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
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
#endif`,b0=`#if defined( USE_POINTS_UV )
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
#endif`,w0=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,T0=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,E0=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,A0=`#if defined( USE_MORPHCOLORS )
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
#endif`,R0=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,C0=`#ifdef USE_MORPHTARGETS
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
#endif`,P0=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,I0=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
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
vec3 nonPerturbedNormal = normal;`,L0=`#ifdef USE_NORMALMAP_OBJECTSPACE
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
#endif`,D0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,N0=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,U0=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
		#ifdef FLIP_SIDED
			vBitangent = - vBitangent;
		#endif
	#endif
#endif`,F0=`#ifdef USE_NORMALMAP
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
#endif`,O0=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,B0=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,k0=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,z0=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,H0=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,G0=`vec3 packNormalToRGB( const in vec3 normal ) {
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
}`,V0=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,W0=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,X0=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,q0=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,Y0=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,$0=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,Z0=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,J0=`#if NUM_SPOT_LIGHT_COORDS > 0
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
#endif`,K0=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_SUN_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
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
#endif`,Q0=`float getShadowMask() {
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
}`,j0=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,t_=`#ifdef USE_SKINNING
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
#endif`,e_=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,n_=`#ifdef USE_SKINNING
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
#endif`,i_=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,s_=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,r_=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,o_=`#ifndef saturate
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
vec3 CustomToneMapping( vec3 color ) { return color; }`,a_=`#ifdef USE_TRANSMISSION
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
#endif`,l_=`#ifdef USE_TRANSMISSION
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
#endif`,c_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,h_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,u_=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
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
#endif`,f_=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,d_=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,p_=`uniform sampler2D t2D;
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
}`,m_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,g_=`uniform float backgroundBlurriness;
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
}`,__=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,x_=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,y_=`#include <common>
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
}`,v_=`#if DEPTH_PACKING == 3200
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
}`,M_=`#define DISTANCE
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
}`,S_=`#define DISTANCE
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
}`,b_=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,w_=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,T_=`uniform float scale;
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
}`,E_=`uniform vec3 diffuse;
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
}`,A_=`#include <common>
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
}`,R_=`uniform vec3 diffuse;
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
}`,C_=`#define LAMBERT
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
}`,P_=`#define LAMBERT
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
}`,I_=`#define MATCAP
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
}`,L_=`#define MATCAP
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
}`,D_=`#define NORMAL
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
}`,N_=`#define NORMAL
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
}`,U_=`#define PHONG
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
}`,F_=`#define PHONG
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
}`,O_=`#define STANDARD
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
}`,B_=`#define STANDARD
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
}`,k_=`#define TOON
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
}`,z_=`#define TOON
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
}`,H_=`uniform float size;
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
}`,G_=`uniform vec3 diffuse;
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
}`,V_=`#include <common>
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
}`,W_=`uniform vec3 color;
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
}`,X_=`uniform float rotation;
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
}`,q_=`uniform vec3 diffuse;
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
}`,ye={alphahash_fragment:pg,alphahash_pars_fragment:mg,alphamap_fragment:gg,alphamap_pars_fragment:_g,alphatest_fragment:xg,alphatest_pars_fragment:yg,aomap_fragment:vg,aomap_pars_fragment:Mg,batching_pars_vertex:Sg,batching_vertex:bg,begin_vertex:wg,beginnormal_vertex:Tg,bsdfs:Eg,iridescence_fragment:Ag,bumpmap_pars_fragment:Rg,clipping_planes_fragment:Cg,clipping_planes_pars_fragment:Pg,clipping_planes_pars_vertex:Ig,clipping_planes_vertex:Lg,color_fragment:Dg,color_pars_fragment:Ng,color_pars_vertex:Ug,color_vertex:Fg,common:Og,defaultnormal_vertex:Bg,displacementmap_pars_vertex:kg,displacementmap_vertex:zg,emissivemap_fragment:Hg,emissivemap_pars_fragment:Gg,colorspace_fragment:Vg,colorspace_pars_fragment:Wg,envmap_fragment:Xg,envmap_common_pars_fragment:qg,envmap_pars_fragment:Yg,envmap_pars_vertex:$g,envmap_physical_pars_fragment:r0,envmap_vertex:Zg,fog_vertex:Jg,fog_pars_vertex:Kg,fog_fragment:Qg,fog_pars_fragment:jg,gradientmap_pars_fragment:t0,lightmap_pars_fragment:e0,lights_lambert_fragment:n0,lights_lambert_pars_fragment:i0,lights_pars_begin:s0,lights_toon_fragment:o0,lights_toon_pars_fragment:a0,lights_phong_fragment:l0,lights_phong_pars_fragment:c0,lights_physical_fragment:h0,lights_physical_pars_fragment:u0,lights_fragment_begin:f0,lights_fragment_maps:d0,lights_fragment_end:p0,lightprobes_pars_fragment:m0,logdepthbuf_fragment:g0,logdepthbuf_pars_fragment:_0,logdepthbuf_pars_vertex:x0,logdepthbuf_vertex:y0,map_fragment:v0,map_pars_fragment:M0,map_particle_fragment:S0,map_particle_pars_fragment:b0,metalnessmap_fragment:w0,metalnessmap_pars_fragment:T0,morphinstance_vertex:E0,morphcolor_vertex:A0,morphnormal_vertex:R0,morphtarget_pars_vertex:C0,morphtarget_vertex:P0,normal_fragment_begin:I0,normal_fragment_maps:L0,normal_pars_fragment:D0,normal_pars_vertex:N0,normal_vertex:U0,normalmap_pars_fragment:F0,clearcoat_normal_fragment_begin:O0,clearcoat_normal_fragment_maps:B0,clearcoat_pars_fragment:k0,iridescence_pars_fragment:z0,opaque_fragment:H0,packing:G0,premultiplied_alpha_fragment:V0,project_vertex:W0,dithering_fragment:X0,dithering_pars_fragment:q0,roughnessmap_fragment:Y0,roughnessmap_pars_fragment:$0,shadowmap_pars_fragment:Z0,shadowmap_pars_vertex:J0,shadowmap_vertex:K0,shadowmask_pars_fragment:Q0,skinbase_vertex:j0,skinning_pars_vertex:t_,skinning_vertex:e_,skinnormal_vertex:n_,specularmap_fragment:i_,specularmap_pars_fragment:s_,tonemapping_fragment:r_,tonemapping_pars_fragment:o_,transmission_fragment:a_,transmission_pars_fragment:l_,uv_pars_fragment:c_,uv_pars_vertex:h_,uv_vertex:u_,worldpos_vertex:f_,background_vert:d_,background_frag:p_,backgroundCube_vert:m_,backgroundCube_frag:g_,cube_vert:__,cube_frag:x_,depth_vert:y_,depth_frag:v_,distance_vert:M_,distance_frag:S_,equirect_vert:b_,equirect_frag:w_,linedashed_vert:T_,linedashed_frag:E_,meshbasic_vert:A_,meshbasic_frag:R_,meshlambert_vert:C_,meshlambert_frag:P_,meshmatcap_vert:I_,meshmatcap_frag:L_,meshnormal_vert:D_,meshnormal_frag:N_,meshphong_vert:U_,meshphong_frag:F_,meshphysical_vert:O_,meshphysical_frag:B_,meshtoon_vert:k_,meshtoon_frag:z_,points_vert:H_,points_frag:G_,shadow_vert:V_,shadow_frag:W_,sprite_vert:X_,sprite_frag:q_},kt={common:{diffuse:{value:new ge(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new pe},alphaMap:{value:null},alphaMapTransform:{value:new pe},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new pe}},envmap:{envMap:{value:null},envMapRotation:{value:new pe},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98},dfgLUT:{value:null}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new pe}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new pe}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new pe},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new pe},normalScale:{value:new wt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new pe},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new pe}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new pe}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new pe}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new ge(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},sunLights:{value:[],properties:{direction:{},color:{}}},sunLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},sunShadowMatrix:{value:[]},sunShadowCascade:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null},probesSH:{value:[]},probesMin:{value:[]},probesMax:{value:[]},probesResolution:{value:[]}},points:{diffuse:{value:new ge(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new pe},alphaTest:{value:0},uvTransform:{value:new pe}},sprite:{diffuse:{value:new ge(16777215)},opacity:{value:1},center:{value:new wt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new pe},alphaMap:{value:null},alphaMapTransform:{value:new pe},alphaTest:{value:0}}},ci={basic:{uniforms:mn([kt.common,kt.specularmap,kt.envmap,kt.aomap,kt.lightmap,kt.fog]),vertexShader:ye.meshbasic_vert,fragmentShader:ye.meshbasic_frag},lambert:{uniforms:mn([kt.common,kt.specularmap,kt.envmap,kt.aomap,kt.lightmap,kt.emissivemap,kt.bumpmap,kt.normalmap,kt.displacementmap,kt.fog,kt.lights,{emissive:{value:new ge(0)},envMapIntensity:{value:1}}]),vertexShader:ye.meshlambert_vert,fragmentShader:ye.meshlambert_frag},phong:{uniforms:mn([kt.common,kt.specularmap,kt.envmap,kt.aomap,kt.lightmap,kt.emissivemap,kt.bumpmap,kt.normalmap,kt.displacementmap,kt.fog,kt.lights,{emissive:{value:new ge(0)},specular:{value:new ge(1118481)},shininess:{value:30},envMapIntensity:{value:1}}]),vertexShader:ye.meshphong_vert,fragmentShader:ye.meshphong_frag},standard:{uniforms:mn([kt.common,kt.envmap,kt.aomap,kt.lightmap,kt.emissivemap,kt.bumpmap,kt.normalmap,kt.displacementmap,kt.roughnessmap,kt.metalnessmap,kt.fog,kt.lights,{emissive:{value:new ge(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:ye.meshphysical_vert,fragmentShader:ye.meshphysical_frag},toon:{uniforms:mn([kt.common,kt.aomap,kt.lightmap,kt.emissivemap,kt.bumpmap,kt.normalmap,kt.displacementmap,kt.gradientmap,kt.fog,kt.lights,{emissive:{value:new ge(0)}}]),vertexShader:ye.meshtoon_vert,fragmentShader:ye.meshtoon_frag},matcap:{uniforms:mn([kt.common,kt.bumpmap,kt.normalmap,kt.displacementmap,kt.fog,{matcap:{value:null}}]),vertexShader:ye.meshmatcap_vert,fragmentShader:ye.meshmatcap_frag},points:{uniforms:mn([kt.points,kt.fog]),vertexShader:ye.points_vert,fragmentShader:ye.points_frag},dashed:{uniforms:mn([kt.common,kt.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:ye.linedashed_vert,fragmentShader:ye.linedashed_frag},depth:{uniforms:mn([kt.common,kt.displacementmap]),vertexShader:ye.depth_vert,fragmentShader:ye.depth_frag},normal:{uniforms:mn([kt.common,kt.bumpmap,kt.normalmap,kt.displacementmap,{opacity:{value:1}}]),vertexShader:ye.meshnormal_vert,fragmentShader:ye.meshnormal_frag},sprite:{uniforms:mn([kt.sprite,kt.fog]),vertexShader:ye.sprite_vert,fragmentShader:ye.sprite_frag},background:{uniforms:{uvTransform:{value:new pe},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:ye.background_vert,fragmentShader:ye.background_frag},backgroundCube:{uniforms:{envMap:{value:null},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new pe}},vertexShader:ye.backgroundCube_vert,fragmentShader:ye.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:ye.cube_vert,fragmentShader:ye.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:ye.equirect_vert,fragmentShader:ye.equirect_frag},distance:{uniforms:mn([kt.common,kt.displacementmap,{referencePosition:{value:new Y},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:ye.distance_vert,fragmentShader:ye.distance_frag},shadow:{uniforms:mn([kt.lights,kt.fog,{color:{value:new ge(0)},opacity:{value:1}}]),vertexShader:ye.shadow_vert,fragmentShader:ye.shadow_frag}};ci.physical={uniforms:mn([ci.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new pe},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new pe},clearcoatNormalScale:{value:new wt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new pe},diffuseRoughness:{value:0},diffuseRoughnessMap:{value:null},diffuseRoughnessMapTransform:{value:new pe},dispersion:{value:0},retroreflectivity:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new pe},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new pe},sheen:{value:0},sheenColor:{value:new ge(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new pe},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new pe},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new pe},transmissionSamplerSize:{value:new wt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new pe},attenuationDistance:{value:0},attenuationColor:{value:new ge(0)},specularColor:{value:new ge(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new pe},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new pe},anisotropyVector:{value:new wt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new pe}}]),vertexShader:ye.meshphysical_vert,fragmentShader:ye.meshphysical_frag};var tc={r:0,b:0,g:0},Y_=new Ue,Vd=new pe;Vd.set(-1,0,0,0,1,0,0,0,1);function $_(n,t,e,i,s,r){let o=new ge(0),a=s===!0?0:1,l,c,h=null,d=0,u=null;function f(x){let M=x.isScene===!0?x.background:null;if(M&&M.isTexture){let v=x.backgroundBlurriness>0;M=t.get(M,v)}return M}function _(x){let M=!1,v=f(x);v===null?m(o,a):v&&v.isColor&&(m(v,1),M=!0);let R=n.xr.getEnvironmentBlendMode();R==="additive"?e.buffers.color.setClear(0,0,0,1,r):R==="alpha-blend"&&e.buffers.color.setClear(0,0,0,0,r),(n.autoClear||M)&&(e.buffers.depth.setTest(!0),e.buffers.depth.setMask(!0),e.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function b(x,M){let v=f(M);v&&v.isCubeTexture?(c===void 0&&(c=new Te(new Yn(1,1,1),new zn({name:"BackgroundCubeMaterial",uniforms:Cs(ci.backgroundCube.uniforms),vertexShader:ci.backgroundCube.vertexShader,fragmentShader:ci.backgroundCube.fragmentShader,side:ln,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),c.geometry.deleteAttribute("normal"),c.geometry.deleteAttribute("uv"),c.onBeforeRender=function(R,w,p){this.matrixWorld.copyPosition(p.matrixWorld)},Object.defineProperty(c.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),i.update(c)),c.material.uniforms.envMap.value=v,c.material.uniforms.backgroundBlurriness.value=M.backgroundBlurriness,c.material.uniforms.backgroundIntensity.value=M.backgroundIntensity,c.material.uniforms.backgroundRotation.value.setFromMatrix4(Y_.makeRotationFromEuler(M.backgroundRotation)).transpose(),v.isRenderTargetTexture===!1&&c.material.uniforms.backgroundRotation.value.premultiply(Vd),c.material.toneMapped=be.getTransfer(v.colorSpace)!==De,(h!==v||d!==v.version||u!==n.toneMapping)&&(c.material.needsUpdate=!0,h=v,d=v.version,u=n.toneMapping),c.layers.enableAll(),x.unshift(c,c.geometry,c.material,0,0,null)):v&&v.isTexture&&(l===void 0&&(l=new Te(new Ai(2,2),new zn({name:"BackgroundMaterial",uniforms:Cs(ci.background.uniforms),vertexShader:ci.background.vertexShader,fragmentShader:ci.background.fragmentShader,side:es,depthTest:!1,depthWrite:!1,fog:!1,allowOverride:!1})),l.geometry.deleteAttribute("normal"),Object.defineProperty(l.material,"map",{get:function(){return this.uniforms.t2D.value}}),i.update(l)),l.material.uniforms.t2D.value=v,l.material.uniforms.backgroundIntensity.value=M.backgroundIntensity,l.material.toneMapped=be.getTransfer(v.colorSpace)!==De,v.matrixAutoUpdate===!0&&v.updateMatrix(),l.material.uniforms.uvTransform.value.copy(v.matrix),(h!==v||d!==v.version||u!==n.toneMapping)&&(l.material.needsUpdate=!0,h=v,d=v.version,u=n.toneMapping),l.layers.enableAll(),x.unshift(l,l.geometry,l.material,0,0,null))}function m(x,M){x.getRGB(tc,Zh(n)),e.buffers.color.setClear(tc.r,tc.g,tc.b,M,r)}function g(){c!==void 0&&(c.geometry.dispose(),c.material.dispose(),c=void 0),l!==void 0&&(l.geometry.dispose(),l.material.dispose(),l=void 0)}return{getClearColor:function(){return o},setClearColor:function(x,M=1){o.set(x),a=M,m(o,a)},getClearAlpha:function(){return a},setClearAlpha:function(x){a=x,m(o,a)},render:_,addToRenderList:b,dispose:g}}function Z_(n,t){let e=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},s=u(null),r=s,o=!1;function a(C,F,H,L,O){let G=!1,U=d(C,L,H,F);r!==U&&(r=U,c(r.object)),G=f(C,L,H,O),G&&_(C,L,H,O),O!==null&&t.update(O,n.ELEMENT_ARRAY_BUFFER),(G||o)&&(o=!1,v(C,F,H,L),O!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,t.get(O).buffer))}function l(){return n.createVertexArray()}function c(C){return n.bindVertexArray(C)}function h(C){return n.deleteVertexArray(C)}function d(C,F,H,L){let O=L.wireframe===!0,G=i[F.id];G===void 0&&(G={},i[F.id]=G);let U=C.isInstancedMesh===!0?C.id:0,X=G[U];X===void 0&&(X={},G[U]=X);let B=X[H.id];B===void 0&&(B={},X[H.id]=B);let W=B[O];return W===void 0&&(W=u(l()),B[O]=W),W}function u(C){let F=[],H=[],L=[];for(let O=0;O<e;O++)F[O]=0,H[O]=0,L[O]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:F,enabledAttributes:H,attributeDivisors:L,object:C,attributes:{},index:null}}function f(C,F,H,L){let O=r.attributes,G=F.attributes,U=0,X=H.getAttributes();for(let B in X)if(X[B].location>=0){let j=O[B],dt=G[B];if(dt===void 0&&(B==="instanceMatrix"&&C.instanceMatrix&&(dt=C.instanceMatrix),B==="instanceColor"&&C.instanceColor&&(dt=C.instanceColor)),j===void 0||j.attribute!==dt||dt&&j.data!==dt.data)return!0;U++}return r.attributesNum!==U||r.index!==L}function _(C,F,H,L){let O={},G=F.attributes,U=0,X=H.getAttributes();for(let B in X)if(X[B].location>=0){let j=G[B];j===void 0&&(B==="instanceMatrix"&&C.instanceMatrix&&(j=C.instanceMatrix),B==="instanceColor"&&C.instanceColor&&(j=C.instanceColor));let dt={};dt.attribute=j,j&&j.data&&(dt.data=j.data),O[B]=dt,U++}r.attributes=O,r.attributesNum=U,r.index=L}function b(){let C=r.newAttributes;for(let F=0,H=C.length;F<H;F++)C[F]=0}function m(C){g(C,0)}function g(C,F){let H=r.newAttributes,L=r.enabledAttributes,O=r.attributeDivisors;H[C]=1,L[C]===0&&(n.enableVertexAttribArray(C),L[C]=1),O[C]!==F&&(n.vertexAttribDivisor(C,F),O[C]=F)}function x(){let C=r.newAttributes,F=r.enabledAttributes;for(let H=0,L=F.length;H<L;H++)F[H]!==C[H]&&(n.disableVertexAttribArray(H),F[H]=0)}function M(C,F,H,L,O,G,U){U===!0?n.vertexAttribIPointer(C,F,H,O,G):n.vertexAttribPointer(C,F,H,L,O,G)}function v(C,F,H,L){b();let O=L.attributes,G=H.getAttributes(),U=F.defaultAttributeValues;for(let X in G){let B=G[X];if(B.location>=0){let W=O[X];if(W===void 0&&(X==="instanceMatrix"&&C.instanceMatrix&&(W=C.instanceMatrix),X==="instanceColor"&&C.instanceColor&&(W=C.instanceColor)),W!==void 0){let j=W.normalized,dt=W.itemSize,It=t.get(W);if(It===void 0)continue;let Z=It.buffer,vt=It.type,Ut=It.bytesPerElement,Ft=vt===n.INT||vt===n.UNSIGNED_INT||W.gpuType===_l;if(W.isInterleavedBufferAttribute){let Ct=W.data,Wt=Ct.isInterleavedBuffer===!0?Ct.stride:Ct.itemSize,ve=W.offset;if(Ct.isInstancedInterleavedBuffer||Ct.isInstancedBufferAttribute){for(let Jt=0;Jt<B.locationSize;Jt++)g(B.location+Jt,Ct.meshPerAttribute);C.isInstancedMesh!==!0&&L._maxInstanceCount===void 0&&(L._maxInstanceCount=Ct.meshPerAttribute*Ct.count)}else for(let Jt=0;Jt<B.locationSize;Jt++)m(B.location+Jt);n.bindBuffer(n.ARRAY_BUFFER,Z);for(let Jt=0;Jt<B.locationSize;Jt++)M(B.location+Jt,dt/B.locationSize,vt,j,Wt*Ut,(ve+dt/B.locationSize*Jt)*Ut,Ft)}else{if(W.isInstancedBufferAttribute){for(let Ct=0;Ct<B.locationSize;Ct++)g(B.location+Ct,W.meshPerAttribute);C.isInstancedMesh!==!0&&L._maxInstanceCount===void 0&&(L._maxInstanceCount=W.meshPerAttribute*W.count)}else for(let Ct=0;Ct<B.locationSize;Ct++)m(B.location+Ct);n.bindBuffer(n.ARRAY_BUFFER,Z);for(let Ct=0;Ct<B.locationSize;Ct++)M(B.location+Ct,dt/B.locationSize,vt,j,dt*Ut,dt/B.locationSize*Ct*Ut,Ft)}}else if(U!==void 0){let j=U[X];if(j!==void 0)switch(j.length){case 2:n.vertexAttrib2fv(B.location,j);break;case 3:n.vertexAttrib3fv(B.location,j);break;case 4:n.vertexAttrib4fv(B.location,j);break;default:n.vertexAttrib1fv(B.location,j)}}}}x()}function R(){E();for(let C in i){let F=i[C];for(let H in F){let L=F[H];for(let O in L){let G=L[O];for(let U in G)h(G[U].object),delete G[U];delete L[O]}}delete i[C]}}function w(C){if(i[C.id]===void 0)return;let F=i[C.id];for(let H in F){let L=F[H];for(let O in L){let G=L[O];for(let U in G)h(G[U].object),delete G[U];delete L[O]}}delete i[C.id]}function p(C){for(let F in i){let H=i[F];for(let L in H){let O=H[L];if(O[C.id]===void 0)continue;let G=O[C.id];for(let U in G)h(G[U].object),delete G[U];delete O[C.id]}}}function y(C){for(let F in i){let H=i[F],L=C.isInstancedMesh===!0?C.id:0,O=H[L];if(O!==void 0){for(let G in O){let U=O[G];for(let X in U)h(U[X].object),delete U[X];delete O[G]}delete H[L],Object.keys(H).length===0&&delete i[F]}}}function E(){A(),o=!0,r!==s&&(r=s,c(r.object))}function A(){s.geometry=null,s.program=null,s.wireframe=!1}return{setup:a,reset:E,resetDefaultState:A,dispose:R,releaseStatesOfGeometry:w,releaseStatesOfObject:y,releaseStatesOfProgram:p,initAttributes:b,enableAttribute:m,disableUnusedAttributes:x}}function J_(n,t,e){let i;function s(l){i=l}function r(l,c){n.drawArrays(i,l,c),e.update(c,i,1)}function o(l,c,h){h!==0&&(n.drawArraysInstanced(i,l,c,h),e.update(c,i,h))}function a(l,c,h){if(h===0)return;t.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,l,0,c,0,h);let u=0;for(let f=0;f<h;f++)u+=c[f];e.update(u,i,1)}this.setMode=s,this.render=r,this.renderInstances=o,this.renderMultiDraw=a}function K_(n,t,e,i){let s;function r(){if(s!==void 0)return s;if(t.has("EXT_texture_filter_anisotropic")===!0){let p=t.get("EXT_texture_filter_anisotropic");s=n.getParameter(p.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else s=0;return s}function o(p){return!(p!==Jn&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(p){let y=p===Zn&&(t.has("EXT_color_buffer_half_float")||t.has("EXT_color_buffer_float"));return!(p!==Mn&&p!==Hn&&!y&&i.convert(p)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE))}function l(p){if(p==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";p="mediump"}return p==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let c=e.precision!==void 0?e.precision:"highp",h=l(c);h!==c&&(oe("WebGLRenderer:",c,"not supported, using",h,"instead."),c=h);let d=e.reversedDepthBuffer===!0&&t.has("EXT_clip_control"),u=e.logarithmicDepthBuffer===!0&&d===!1;e.reversedDepthBuffer===!0&&d===!1&&oe("WebGLRenderer: Unable to use reversed depth buffer due to missing EXT_clip_control extension. Fallback to default depth buffer."),e.logarithmicDepthBuffer===!0&&d===!0&&oe("WebGLRenderer: Logarithmic depth buffer is ignored when reversed depth buffer is enabled.");let f=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),_=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),b=n.getParameter(n.MAX_TEXTURE_SIZE),m=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),g=n.getParameter(n.MAX_VERTEX_ATTRIBS),x=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),M=n.getParameter(n.MAX_VARYING_VECTORS),v=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),R=n.getParameter(n.MAX_SAMPLES),w=n.getParameter(n.SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:r,getMaxPrecision:l,textureFormatReadable:o,textureTypeReadable:a,precision:c,logarithmicDepthBuffer:u,reversedDepthBuffer:d,maxTextures:f,maxVertexTextures:_,maxTextureSize:b,maxCubemapSize:m,maxAttributes:g,maxVertexUniforms:x,maxVaryings:M,maxFragmentUniforms:v,maxSamples:R,samples:w}}function Q_(n){let t=this,e=null,i=0,s=!1,r=!1,o=new En,a=new pe,l={value:null,needsUpdate:!1};this.uniform=l,this.numPlanes=0,this.numIntersection=0,this.init=function(d,u){let f=d.length!==0||u||i!==0||s;return s=u,i=d.length,f},this.beginShadows=function(){r=!0,h(null)},this.endShadows=function(){r=!1},this.setGlobalState=function(d,u){e=h(d,u,0)},this.setState=function(d,u,f){let _=d.clippingPlanes,b=d.clipIntersection,m=d.clipShadows,g=n.get(d);if(!s||_===null||_.length===0||r&&!m)r?h(null):c();else{let x=r?0:i,M=x*4,v=g.clippingState||null;l.value=v,v=h(_,u,M,f);for(let R=0;R!==M;++R)v[R]=e[R];g.clippingState=v,this.numIntersection=b?this.numPlanes:0,this.numPlanes+=x}};function c(){l.value!==e&&(l.value=e,l.needsUpdate=i>0),t.numPlanes=i,t.numIntersection=0}function h(d,u,f,_){let b=d!==null?d.length:0,m=null;if(b!==0){if(m=l.value,_!==!0||m===null){let g=f+b*4,x=u.matrixWorldInverse;a.getNormalMatrix(x),(m===null||m.length<g)&&(m=new Float32Array(g));for(let M=0,v=f;M!==b;++M,v+=4)o.copy(d[M]).applyMatrix4(x,a),o.normal.toArray(m,v),m[v+3]=o.constant}l.value=m,l.needsUpdate=!0}return t.numPlanes=b,t.numIntersection=0,m}}var Fo=class extends An{constructor(t=1,e={}){super(t,t,e),this.isWebGLCubeRenderTarget=!0;let i={width:t,height:t,depth:1},s=[i,i,i,i,i,i];this.texture=new to(s),this._setTextureOptions(e),this.texture.isRenderTargetTexture=!0}fromEquirectangularTexture(t,e){this.texture.type=e.type,this.texture.colorSpace=e.colorSpace,this.texture.generateMipmaps=e.generateMipmaps,this.texture.minFilter=e.minFilter,this.texture.magFilter=e.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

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
			`},s=new Yn(5,5,5),r=new zn({name:"CubemapFromEquirect",uniforms:Cs(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:ln,blending:Ts});r.uniforms.tEquirect.value=e;let o=new Te(s,r),a=e.minFilter;return e.minFilter===Ci&&(e.minFilter=_n),new fr(1,10,this).update(t,o),e.minFilter=a,o.geometry.dispose(),o.material.dispose(),this}clear(t,e=!0,i=!0,s=!0){let r=t.getRenderTarget();for(let o=0;o<6;o++)t.setRenderTarget(this,o),t.clear(e,i,s);t.setRenderTarget(r)}},Md=256,j_=3,tx=20,Wd=256,Xd=16,ex=3,nx=new Y,ix=new ge,yr=class n{constructor(t){this._renderer=t,this._cubeSize=0,this._sourceTarget=null,this._cubeCamera=new fr(1,10,null),this._boxMesh=new Te(new Yn(5,5,5),null),this._cubemapMaterial=null,this._equirectMaterial=null,this._blurMaterial=null,this._ggxMaterial=null,this._integrationMaterial=null}fromScene(t,e=0,i=.1,s=100,r={}){let{size:o=256,position:a=nx}=r,l=this._renderer;this._setSize(o);let c=this._allocateTarget(),h=this._getSourceTarget(!0);e>0&&(h.texture.mipmapsAutoUpdate=!1);let d=l.autoClear,u=l.autoClearColor,f=l.autoClearDepth,_=l.autoClearStencil,b=t.background;l.autoClear=!0,l.autoClearColor=!0,l.autoClearDepth=!0,l.autoClearStencil=!0,b===null&&(t.background=l.getClearColor(ix));let m=new fr(i,s,h);return m.position.copy(a),m.update(l,t),l.autoClear=d,l.autoClearColor=u,l.autoClearDepth=f,l.autoClearStencil=_,t.background=b,e>0&&(h.texture.mipmapsAutoUpdate=!0,this._blur(c,e)),this._applyPMREM(c),c}fromEquirectangular(t,e=null){return this._fromTexture(t,e)}fromCubemap(t,e=null){return this._fromTexture(t,e)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=wd(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=bd(),this._compileMaterial(this._equirectMaterial))}dispose(){this._sourceTarget!==null&&this._sourceTarget.dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose(),this._blurMaterial!==null&&this._blurMaterial.dispose(),this._ggxMaterial!==null&&this._ggxMaterial.dispose(),this._integrationMaterial!==null&&this._integrationMaterial.dispose(),this._boxMesh.geometry.dispose()}static lodToRoughness(t,e){return e>0?1-Math.sqrt(1-t/e):0}_setSize(t){this._cubeSize=Math.max(Md,fd(t))}_fromTexture(t,e){t.mapping===As||t.mapping===mr?this._setSize(t.image.length===0?Md:t.image[0].width||t.image[0].image.width):this._setSize(t.image.width/4);let i=e||this._allocateTarget();return this._textureToCubemap(t),this._applyPMREM(i),i}_allocateTarget(){let t=this._cubeSize,e=Sd(t,!1,!1),i=Math.log2(t)-j_;for(let s=0;s<=i;s++)e.texture.mipmaps.push({width:t>>s,height:t>>s});return e.texture.name="PMREM",e.texture.isPMREMTexture=!0,e}_getSourceTarget(t=!1){let e=this._cubeSize,i=this._sourceTarget;return(i===null||i.width!==e||t&&i.depthBuffer===!1)&&(i!==null&&i.dispose(),this._sourceTarget=Sd(e,!0,t)),this._sourceTarget}_compileMaterial(t){this._boxMesh.material=t,this._renderer.compile(this._boxMesh,this._cubeCamera.children[0])}_renderCube(t,e,i){let s=this._boxMesh,r=this._cubeCamera;s.material=i,r.renderTarget=t,r.activeMipmapLevel=e;let o=t.width>>e;t.viewport.set(0,0,o,o),r.update(this._renderer,s),t.viewport.set(0,0,t.width,t.height)}_textureToCubemap(t){let e;t.mapping===As||t.mapping===mr?(this._cubemapMaterial===null&&(this._cubemapMaterial=wd()),e=this._cubemapMaterial,e.uniforms.flipEnvMap.value=t.isRenderTargetTexture===!1?-1:1):(this._equirectMaterial===null&&(this._equirectMaterial=bd()),e=this._equirectMaterial),e.uniforms.envMap.value=t,this._renderCube(this._getSourceTarget(),0,e)}_applyPMREM(t){this._ggxMaterial===null&&(this._ggxMaterial=sx(),this._integrationMaterial=rx());let e=this._cubeSize,i=t.texture.mipmaps.length-1,s=this._ggxMaterial.uniforms;s.envMap.value=this._sourceTarget.texture;let r=this._integrationMaterial.uniforms;r.envMap.value=this._sourceTarget.texture,r.sourceLod.value=Math.log2(e/Xd);for(let o=0;o<=i;o++){let a=n.lodToRoughness(o,i);if(o>i-ex)r.roughness.value=a,this._renderCube(t,o,this._integrationMaterial);else{let l=a>0?Math.log2(e)+.5*Math.log2(6/(Wd*Math.pow(a,4)))+.5:0;s.roughness.value=a,s.lodBias.value=l,this._renderCube(t,o,this._ggxMaterial)}}}_blur(t,e){this._blurMaterial===null&&(this._blurMaterial=ox());let i=this._blurMaterial,s=i.uniforms,r=this._sourceTarget;s.sigma.value=Math.min(e,Math.PI)/Math.SQRT2,s.envMap.value=r.texture,this._renderCube(t,0,i),s.envMap.value=t.texture,this._renderCube(r,0,i)}};function Sd(n,t,e){return new Fo(n,{minFilter:Ci,generateMipmaps:t,type:Zn,colorSpace:Wr,depthBuffer:e})}function Oo(n,t,e){return new zn({name:n,uniforms:t,vertexShader:ye.cube_vert,fragmentShader:e,side:ln,blending:Ts,depthTest:!1,depthWrite:!1})}function sx(){return Oo("PMREMGGXConvolution",{envMap:{value:null},roughness:{value:0},lodBias:{value:0}},`

		#define GGX_SAMPLES ${Wd}u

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
	`)}function rx(){return Oo("PMREMGGXIntegration",{envMap:{value:null},roughness:{value:0},sourceLod:{value:0},sourceSize:{value:Xd}},`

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
	`)}function ox(){return Oo("PMREMSphericalGaussianBlur",{envMap:{value:null},sigma:{value:0}},`

		#define SAMPLES ${tx}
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
	`)}function bd(){return Oo("PMREMEquirectangularToCubemap",{envMap:{value:null}},`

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
	`)}function wd(){return Oo("PMREMCubemapToCubemap",{envMap:{value:null},flipEnvMap:{value:-1}},`

		varying vec3 vWorldDirection;

		uniform samplerCube envMap;
		uniform float flipEnvMap;

		void main() {

			gl_FragColor = vec4( textureCube( envMap, vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) ).rgb, 1.0 );

		}
	`)}function ax(n){let t=new WeakMap,e=new WeakMap,i=null;function s(u,f=!1){return u==null?null:f?o(u):r(u)}function r(u){if(u&&u.isTexture){let f=u.mapping;if(f===pl||f===ml)if(t.has(u)){let _=t.get(u).texture;return a(_,u.mapping)}else{let _=u.image;if(_&&_.height>0){let b=new Fo(_.height);return b.fromEquirectangularTexture(n,u),t.set(u,b),u.addEventListener("dispose",c),a(b.texture,u.mapping)}else return null}}return u}function o(u){if(u&&u.isTexture&&u.isPMREMTexture!==!0){let f=u.mapping,_=f===pl||f===ml,b=f===As||f===mr;if(_||b){let m=e.get(u),g=m!==void 0?m.texture.pmremVersion:0;if(u.isRenderTargetTexture&&u.pmremVersion!==g)return i===null&&(i=new yr(n)),m=_?i.fromEquirectangular(u,m):i.fromCubemap(u,m),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),m.texture;if(m!==void 0)return m.texture;{let x=u.image;return _&&x&&x.height>0||b&&x&&l(x)?(i===null&&(i=new yr(n)),m=_?i.fromEquirectangular(u):i.fromCubemap(u),m.texture.pmremVersion=u.pmremVersion,e.set(u,m),u.addEventListener("dispose",h),m.texture):null}}}return u}function a(u,f){return f===pl?u.mapping=As:f===ml&&(u.mapping=mr),u}function l(u){let f=0,_=6;for(let b=0;b<_;b++)u[b]!==void 0&&f++;return f===_}function c(u){let f=u.target;f.removeEventListener("dispose",c);let _=t.get(f);_!==void 0&&(t.delete(f),_.dispose())}function h(u){let f=u.target;f.removeEventListener("dispose",h);let _=e.get(f);_!==void 0&&(e.delete(f),_.dispose())}function d(){t=new WeakMap,e=new WeakMap,i!==null&&(i.dispose(),i=null)}return{get:s,dispose:d}}function lx(n){let t={};function e(i){if(t[i]!==void 0)return t[i];let s=n.getExtension(i);return t[i]=s,s}return{has:function(i){return e(i)!==null},init:function(){e("EXT_color_buffer_float"),e("WEBGL_clip_cull_distance"),e("OES_texture_float_linear"),e("EXT_color_buffer_half_float"),e("WEBGL_multisampled_render_to_texture"),e("WEBGL_render_shared_exponent")},get:function(i){let s=e(i);return s===null&&_s("WebGLRenderer: "+i+" extension not supported."),s}}}function cx(n,t,e,i){let s={},r=new WeakMap,o=new FinalizationRegistry(_=>delete s[_]);function a(_){l(_.target)}function l(_){_.index!==null&&t.remove(_.index);for(let m in _.attributes)t.remove(_.attributes[m]);_.removeEventListener("dispose",a),delete s[_.id],o.unregister(_);let b=r.get(_);b&&(t.remove(b),r.delete(_)),i.releaseStatesOfGeometry(_),_.isInstancedBufferGeometry===!0&&delete _._maxInstanceCount,e.memory.geometries--}function c(_,b){return s[b.id]!==void 0||(b.addEventListener("dispose",a),s[b.id]=new WeakRef(b),o.register(b,b.id,b),e.memory.geometries++),b}function h(_){let b=_.attributes;for(let m in b)t.update(b[m],n.ARRAY_BUFFER)}function d(_){let b=_.index,m=_.attributes.position,g=0;if(m===void 0)return;let x=b!==null?b.array.length:m.array.length/3-1,M=m.count>=65535?Zr:$r,v=new M(Math.ceil(x/3)*6,1),R=v.array;if(b!==null){let p=b.array;g=b.version;for(let y=0,E=0;y<x;y+=3){let A=p[y+0],C=p[y+1],F=p[y+2];R[E++]=A,R[E++]=C,R[E++]=C,R[E++]=F,R[E++]=F,R[E++]=A}}else{g=m.version;for(let p=0,y=0;p<x;p+=3){let E=p+0,A=p+1,C=p+2;R[y++]=E,R[y++]=A,R[y++]=A,R[y++]=C,R[y++]=C,R[y++]=E}}v.version=g;let w=r.get(_);w&&t.remove(w),r.set(_,v)}function u(_){let b=r.get(_);if(b){let m=_.index;m!==null&&b.version<m.version&&d(_)}else d(_);return r.get(_)}function f(){for(let _ in s){let b=s[_].deref();b!==void 0&&l(b)}}return{get:c,update:h,getWireframeAttribute:u,dispose:f}}function hx(n,t,e){let i;function s(d){i=d}let r,o;function a(d){r=d.type,o=d.bytesPerElement}function l(d,u){n.drawElements(i,u,r,d*o),e.update(u,i,1)}function c(d,u,f){f!==0&&(n.drawElementsInstanced(i,u,r,d*o,f),e.update(u,i,f))}function h(d,u,f){if(f===0)return;t.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,u,0,r,d,0,f);let b=0;for(let m=0;m<f;m++)b+=u[m];e.update(b,i,1)}this.setMode=s,this.setIndex=a,this.render=l,this.renderInstances=c,this.renderMultiDraw=h}function ux(n){let t={geometries:0,textures:0},e={frame:0,calls:0,triangles:0,points:0,lines:0};function i(r,o,a){switch(e.calls++,o){case n.TRIANGLES:e.triangles+=a*(r/3);break;case n.LINES:e.lines+=a*(r/2);break;case n.LINE_STRIP:e.lines+=a*(r-1);break;case n.LINE_LOOP:e.lines+=a*r;break;case n.POINTS:e.points+=a*r;break;default:le("WebGLInfo: Unknown draw mode:",o);break}}function s(){e.calls=0,e.triangles=0,e.points=0,e.lines=0}return{memory:t,render:e,programs:null,autoReset:!0,reset:s,update:i}}function fx(n,t,e){let i=new WeakMap,s=new Ge;function r(o,a,l){let c=o.morphTargetInfluences,h=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,d=h!==void 0?h.length:0,u=i.get(a);if(u===void 0||u.count!==d){let E=function(){p.dispose(),i.delete(a),a.removeEventListener("dispose",E)};u!==void 0&&u.texture.dispose();let f=a.morphAttributes.position!==void 0,_=a.morphAttributes.normal!==void 0,b=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],g=a.morphAttributes.normal||[],x=a.morphAttributes.color||[],M=0;f===!0&&(M=1),_===!0&&(M=2),b===!0&&(M=3);let v=a.attributes.position.count*M,R=1;v>t.maxTextureSize&&(R=Math.ceil(v/t.maxTextureSize),v=t.maxTextureSize);let w=new Float32Array(v*R*4*d),p=new Yr(w,v,R,d);p.type=Hn,p.needsUpdate=!0;let y=M*4;for(let A=0;A<d;A++){let C=m[A],F=g[A],H=x[A],L=v*R*4*A;for(let O=0;O<C.count;O++){let G=O*y;f===!0&&(s.fromBufferAttribute(C,O),w[L+G+0]=s.x,w[L+G+1]=s.y,w[L+G+2]=s.z,w[L+G+3]=0),_===!0&&(s.fromBufferAttribute(F,O),w[L+G+4]=s.x,w[L+G+5]=s.y,w[L+G+6]=s.z,w[L+G+7]=0),b===!0&&(s.fromBufferAttribute(H,O),w[L+G+8]=s.x,w[L+G+9]=s.y,w[L+G+10]=s.z,w[L+G+11]=H.itemSize===4?s.w:1)}}u={count:d,texture:p,size:new wt(v,R)},i.set(a,u),a.addEventListener("dispose",E)}if(o.isInstancedMesh===!0&&o.morphTexture!==null)l.getUniforms().setValue(n,"morphTexture",o.morphTexture,e);else{let f=0;for(let b=0;b<c.length;b++)f+=c[b];let _=a.morphTargetsRelative?1:1-f;l.getUniforms().setValue(n,"morphTargetBaseInfluence",_),l.getUniforms().setValue(n,"morphTargetInfluences",c)}l.getUniforms().setValue(n,"morphTargetsTexture",u.texture,e),l.getUniforms().setValue(n,"morphTargetsTextureSize",u.size)}return{update:r}}function dx(n,t,e,i,s){let r=new WeakMap;function o(c){let h=s.render.frame,d=c.geometry,u=t.get(c,d);if(r.get(u)!==h&&(t.update(u),r.set(u,h)),c.isInstancedMesh&&(c.hasEventListener("dispose",l)===!1&&c.addEventListener("dispose",l),r.get(c)!==h&&(e.update(c.instanceMatrix,n.ARRAY_BUFFER),c.instanceColor!==null&&e.update(c.instanceColor,n.ARRAY_BUFFER),r.set(c,h))),c.isSkinnedMesh){let f=c.skeleton;r.get(f)!==h&&(f.update(),r.set(f,h))}return u}function a(){r=new WeakMap}function l(c){let h=c.target;h.removeEventListener("dispose",l),i.releaseStatesOfObject(h),e.remove(h.instanceMatrix),h.instanceColor!==null&&e.remove(h.instanceColor)}return{update:o,dispose:a}}var px={[Ch]:"LINEAR_TONE_MAPPING",[Ph]:"REINHARD_TONE_MAPPING",[Ih]:"CINEON_TONE_MAPPING",[Lh]:"ACES_FILMIC_TONE_MAPPING",[Nh]:"AGX_TONE_MAPPING",[To]:"NEUTRAL_TONE_MAPPING",[Dh]:"CUSTOM_TONE_MAPPING"};function mx(n,t,e,i,s,r){let o=new An(t,e,{type:n,depthBuffer:s,stencilBuffer:r,samples:i?4:0,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,resolveDepthBuffer:!1,resolveStencilBuffer:!1}),a=null,l=null,c=null,h=new an;h.setAttribute("position",new we([-1,3,0,-1,-1,0,3,-1,0],3)),h.setAttribute("uv",new we([0,2,0,0,2,0],2));let d=new Qa({uniforms:{tDiffuse:{value:null}},vertexShader:`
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
			}`,depthTest:!1,depthWrite:!1}),u=new Te(h,d),f=new ws(-1,1,1,-1,0,1),_=null,b=null,m=!1,g,x=null,M=[],v=!1;this.setSize=function(R,w){o.setSize(R,w),a!==null&&a.setSize(R,w),l!==null&&l.setSize(R,w);for(let p=0;p<M.length;p++){let y=M[p];y.setSize&&y.setSize(R,w)}},this.setEffects=function(R){M=R,v=M.length>0&&M[0].isRenderPass===!0;let w=o.width,p=o.height;M.length>0&&a===null&&(a=new An(w,p,{type:Zn,depthBuffer:!1,stencilBuffer:!1}),l=new An(w,p,{type:Zn,depthBuffer:!1,stencilBuffer:!1}));let y=s===!0&&M.some(E=>E.needsDepthTexture===!0);y!==(o.depthTexture!==null)&&(y===!0&&c===null&&(c=new Ei(w,p),r===!0&&(c.format=Pi,c.type=Rs)),o.dispose(),o.depthTexture=y?c:null,o.resolveDepthBuffer=y,o.storeMultisampledDepthBuffer=y);for(let E=0;E<M.length;E++){let A=M[E];A.setSize&&A.setSize(w,p),y&&A.needsDepthTexture===!0&&A.setDepthTexture&&A.setDepthTexture(c)}},this.begin=function(R,w){if(m||R.toneMapping===ai&&M.length===0)return!1;if(x=w,w!==null){let p=w.width,y=w.height;(o.width!==p||o.height!==y)&&this.setSize(p,y)}return v===!1&&R.setRenderTarget(o),g=R.toneMapping,R.toneMapping=ai,!0},this.hasRenderPass=function(){return v},this.end=function(R,w){R.toneMapping=g,m=!0;let p=o,y=a;for(let E=0;E<M.length;E++){let A=M[E];A.enabled!==!1&&(A.render(R,y,p,w),A.needsSwap!==!1&&(p=y,y=y===a?l:a))}if(_!==R.outputColorSpace||b!==R.toneMapping){_=R.outputColorSpace,b=R.toneMapping,d.defines={},be.getTransfer(_)===De&&(d.defines.SRGB_TRANSFER="");let E=px[b];E&&(d.defines[E]=""),d.needsUpdate=!0}d.uniforms.tDiffuse.value=p.texture,R.setRenderTarget(x),R.render(u,f),x=null,m=!1},this.isCompositing=function(){return m},this.dispose=function(){o.dispose(),a!==null&&a.dispose(),l!==null&&l.dispose(),h.dispose(),d.dispose()}}var qd=new pn,Yd=new Ei(1,1),$d=new eo(1),Zd=new Yr,Jd=new Wa,Kd=new to,Td=[],Ed=[],Ad=new Float32Array(16),Rd=new Float32Array(9),Cd=new Float32Array(4);function vr(n,t,e){let i=n[0];if(i<=0||i>0)return n;let s=t*e,r=Td[s];if(r===void 0&&(r=new Float32Array(s),Td[s]=r),t!==0){i.toArray(r,0);for(let o=1,a=0;o!==t;++o)a+=e,n[o].toArray(r,a)}return r}function je(n,t){if(n.length!==t.length)return!1;for(let e=0,i=n.length;e<i;e++)if(n[e]!==t[e])return!1;return!0}function tn(n,t){for(let e=0,i=t.length;e<i;e++)n[e]=t[e]}function ic(n,t){let e=Ed[t];e===void 0&&(e=new Int32Array(t),Ed[t]=e);for(let i=0;i!==t;++i)e[i]=n.allocateTextureUnit();return e}function gx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1f(this.addr,t),e[0]=t)}function _x(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2f(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(je(e,t))return;n.uniform2fv(this.addr,t),tn(e,t)}}function xx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3f(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else if(t.r!==void 0)(e[0]!==t.r||e[1]!==t.g||e[2]!==t.b)&&(n.uniform3f(this.addr,t.r,t.g,t.b),e[0]=t.r,e[1]=t.g,e[2]=t.b);else{if(je(e,t))return;n.uniform3fv(this.addr,t),tn(e,t)}}function yx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4f(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(je(e,t))return;n.uniform4fv(this.addr,t),tn(e,t)}}function vx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(je(e,t))return;n.uniformMatrix2fv(this.addr,!1,t),tn(e,t)}else{if(je(e,i))return;Cd.set(i),n.uniformMatrix2fv(this.addr,!1,Cd),tn(e,i)}}function Mx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(je(e,t))return;n.uniformMatrix3fv(this.addr,!1,t),tn(e,t)}else{if(je(e,i))return;Rd.set(i),n.uniformMatrix3fv(this.addr,!1,Rd),tn(e,i)}}function Sx(n,t){let e=this.cache,i=t.elements;if(i===void 0){if(je(e,t))return;n.uniformMatrix4fv(this.addr,!1,t),tn(e,t)}else{if(je(e,i))return;Ad.set(i),n.uniformMatrix4fv(this.addr,!1,Ad),tn(e,i)}}function bx(n,t){let e=this.cache;e[0]!==t&&(n.uniform1i(this.addr,t),e[0]=t)}function wx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2i(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(je(e,t))return;n.uniform2iv(this.addr,t),tn(e,t)}}function Tx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3i(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(je(e,t))return;n.uniform3iv(this.addr,t),tn(e,t)}}function Ex(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4i(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(je(e,t))return;n.uniform4iv(this.addr,t),tn(e,t)}}function Ax(n,t){let e=this.cache;e[0]!==t&&(n.uniform1ui(this.addr,t),e[0]=t)}function Rx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y)&&(n.uniform2ui(this.addr,t.x,t.y),e[0]=t.x,e[1]=t.y);else{if(je(e,t))return;n.uniform2uiv(this.addr,t),tn(e,t)}}function Cx(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z)&&(n.uniform3ui(this.addr,t.x,t.y,t.z),e[0]=t.x,e[1]=t.y,e[2]=t.z);else{if(je(e,t))return;n.uniform3uiv(this.addr,t),tn(e,t)}}function Px(n,t){let e=this.cache;if(t.x!==void 0)(e[0]!==t.x||e[1]!==t.y||e[2]!==t.z||e[3]!==t.w)&&(n.uniform4ui(this.addr,t.x,t.y,t.z,t.w),e[0]=t.x,e[1]=t.y,e[2]=t.z,e[3]=t.w);else{if(je(e,t))return;n.uniform4uiv(this.addr,t),tn(e,t)}}function sc(n){return n.version===0&&(n.compareFunction=Wh,n.needsUpdate=!0),n}function Ix(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_2D_SHADOW?r=sc(Yd):r=qd,e.setTexture2D(t||r,s)}function Lx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture3D(t||Jd,s)}function Dx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s);let r;this.type===n.SAMPLER_CUBE_SHADOW?r=sc($d):r=Kd,e.setTextureCube(t||r,s)}function Nx(n,t,e){let i=this.cache,s=e.allocateTextureUnit();i[0]!==s&&(n.uniform1i(this.addr,s),i[0]=s),e.setTexture2DArray(t||Zd,s)}function Ux(n){switch(n){case 5126:return gx;case 35664:return _x;case 35665:return xx;case 35666:return yx;case 35674:return vx;case 35675:return Mx;case 35676:return Sx;case 5124:case 35670:return bx;case 35667:case 35671:return wx;case 35668:case 35672:return Tx;case 35669:case 35673:return Ex;case 5125:return Ax;case 36294:return Rx;case 36295:return Cx;case 36296:return Px;case 35678:case 36198:case 36298:case 36306:case 35682:return Ix;case 35679:case 36299:case 36307:return Lx;case 35680:case 36300:case 36308:case 36293:return Dx;case 36289:case 36303:case 36311:case 36292:return Nx}}function Fx(n,t){n.uniform1fv(this.addr,t)}function Ox(n,t){let e=vr(t,this.size,2);n.uniform2fv(this.addr,e)}function Bx(n,t){let e=vr(t,this.size,3);n.uniform3fv(this.addr,e)}function kx(n,t){let e=vr(t,this.size,4);n.uniform4fv(this.addr,e)}function zx(n,t){let e=vr(t,this.size,4);n.uniformMatrix2fv(this.addr,!1,e)}function Hx(n,t){let e=vr(t,this.size,9);n.uniformMatrix3fv(this.addr,!1,e)}function Gx(n,t){let e=vr(t,this.size,16);n.uniformMatrix4fv(this.addr,!1,e)}function Vx(n,t){n.uniform1iv(this.addr,t)}function Wx(n,t){n.uniform2iv(this.addr,t)}function Xx(n,t){n.uniform3iv(this.addr,t)}function qx(n,t){n.uniform4iv(this.addr,t)}function Yx(n,t){n.uniform1uiv(this.addr,t)}function $x(n,t){n.uniform2uiv(this.addr,t)}function Zx(n,t){n.uniform3uiv(this.addr,t)}function Jx(n,t){n.uniform4uiv(this.addr,t)}function Kx(n,t,e){let i=this.cache,s=t.length,r=ic(e,s);je(i,r)||(n.uniform1iv(this.addr,r),tn(i,r));let o;this.type===n.SAMPLER_2D_SHADOW?o=sc(Yd):o=qd;for(let a=0;a!==s;++a)e.setTexture2D(t[a]||o,r[a])}function Qx(n,t,e){let i=this.cache,s=t.length,r=ic(e,s);je(i,r)||(n.uniform1iv(this.addr,r),tn(i,r));for(let o=0;o!==s;++o)e.setTexture3D(t[o]||Jd,r[o])}function jx(n,t,e){let i=this.cache,s=t.length,r=ic(e,s);je(i,r)||(n.uniform1iv(this.addr,r),tn(i,r));let o;this.type===n.SAMPLER_CUBE_SHADOW?o=sc($d):o=Kd;for(let a=0;a!==s;++a)e.setTextureCube(t[a]||o,r[a])}function ty(n,t,e){let i=this.cache,s=t.length,r=ic(e,s);je(i,r)||(n.uniform1iv(this.addr,r),tn(i,r));for(let o=0;o!==s;++o)e.setTexture2DArray(t[o]||Zd,r[o])}function ey(n){switch(n){case 5126:return Fx;case 35664:return Ox;case 35665:return Bx;case 35666:return kx;case 35674:return zx;case 35675:return Hx;case 35676:return Gx;case 5124:case 35670:return Vx;case 35667:case 35671:return Wx;case 35668:case 35672:return Xx;case 35669:case 35673:return qx;case 5125:return Yx;case 36294:return $x;case 36295:return Zx;case 36296:return Jx;case 35678:case 36198:case 36298:case 36306:case 35682:return Kx;case 35679:case 36299:case 36307:return Qx;case 35680:case 36300:case 36308:case 36293:return jx;case 36289:case 36303:case 36311:case 36292:return ty}}var ou=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.setValue=Ux(e.type)}},au=class{constructor(t,e,i){this.id=t,this.addr=i,this.cache=[],this.type=e.type,this.size=e.size,this.setValue=ey(e.type)}},lu=class{constructor(t){this.id=t,this.seq=[],this.map={}}setValue(t,e,i){let s=this.seq;for(let r=0,o=s.length;r!==o;++r){let a=s[r];a.setValue(t,e[a.id],i)}}},su=/(\w+)(\])?(\[|\.)?/g;function Pd(n,t){n.seq.push(t),n.map[t.id]=t}function ny(n,t,e){let i=n.name,s=i.length;for(su.lastIndex=0;;){let r=su.exec(i),o=su.lastIndex,a=r[1],l=r[2]==="]",c=r[3];if(l&&(a=a|0),c===void 0||c==="["&&o+2===s){Pd(e,c===void 0?new ou(a,n,t):new au(a,n,t));break}else{let d=e.map[a];d===void 0&&(d=new lu(a),Pd(e,d)),e=d}}}var xr=class{constructor(t,e){this.seq=[],this.map={};let i=t.getProgramParameter(e,t.ACTIVE_UNIFORMS);for(let o=0;o<i;++o){let a=t.getActiveUniform(e,o),l=t.getUniformLocation(e,a.name);ny(a,l,this)}let s=[],r=[];for(let o of this.seq)o.type===t.SAMPLER_2D_SHADOW||o.type===t.SAMPLER_CUBE_SHADOW||o.type===t.SAMPLER_2D_ARRAY_SHADOW?s.push(o):r.push(o);s.length>0&&(this.seq=s.concat(r))}setValue(t,e,i,s){let r=this.map[e];r!==void 0&&r.setValue(t,i,s)}setOptional(t,e,i){let s=e[i];s!==void 0&&this.setValue(t,i,s)}static upload(t,e,i,s){for(let r=0,o=e.length;r!==o;++r){let a=e[r],l=i[a.id];l.needsUpdate!==!1&&a.setValue(t,l.value,s)}}static seqWithValue(t,e){let i=[];for(let s=0,r=t.length;s!==r;++s){let o=t[s];o.id in e&&i.push(o)}return i}};function Id(n,t,e){let i=n.createShader(t);return n.shaderSource(i,e),n.compileShader(i),i}var iy=37297,sy=0;function ry(n,t){let e=n.split(`
`),i=[],s=Math.max(t-6,0),r=Math.min(t+6,e.length);for(let o=s;o<r;o++){let a=o+1;i.push(`${a===t?">":" "} ${a}: ${e[o]}`)}return i.join(`
`)}var Ld=new pe;function oy(n){be._getMatrix(Ld,be.workingColorSpace,n);let t=`mat3( ${Ld.elements.map(e=>e.toFixed(4))} )`;switch(be.getTransfer(n)){case Xr:return[t,"LinearTransferOETF"];case De:return[t,"sRGBTransferOETF"];default:return oe("WebGLProgram: Unsupported color space: ",n),[t,"LinearTransferOETF"]}}function Dd(n,t,e){let i=n.getShaderParameter(t,n.COMPILE_STATUS),r=(n.getShaderInfoLog(t)||"").trim();if(i&&r==="")return"";let o=/ERROR: 0:(\d+)/.exec(r);if(o){let a=parseInt(o[1]);return e.toUpperCase()+`

`+r+`

`+ry(n.getShaderSource(t),a)}else return r}function ay(n,t){let e=oy(t);return[`vec4 ${n}( vec4 value ) {`,`	return ${e[1]}( vec4( ${e[0]} * value.rgb, value.a ) );`,"}"].join(`
`)}var ly={[Ch]:"Linear",[Ph]:"Reinhard",[Ih]:"Cineon",[Lh]:"ACESFilmic",[Nh]:"AgX",[To]:"Neutral",[Dh]:"Custom"};function cy(n,t){let e=ly[t];return e===void 0?(oe("WebGLProgram: Unsupported toneMapping:",t),"vec3 "+n+"( vec3 color ) { return LinearToneMapping( color ); }"):"vec3 "+n+"( vec3 color ) { return "+e+"ToneMapping( color ); }"}var ec=new Y;function hy(){be.getLuminanceCoefficients(ec);let n=ec.x.toFixed(4),t=ec.y.toFixed(4),e=ec.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${t}, ${e} );`,"	return dot( weights, rgb );","}"].join(`
`)}function uy(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(Uo).join(`
`)}function fy(n){let t=[];for(let e in n){let i=n[e];i!==!1&&t.push("#define "+e+" "+i)}return t.join(`
`)}function dy(n,t){let e={},i=n.getProgramParameter(t,n.ACTIVE_ATTRIBUTES);for(let s=0;s<i;s++){let r=n.getActiveAttrib(t,s),o=r.name,a=1;r.type===n.FLOAT_MAT2&&(a=2),r.type===n.FLOAT_MAT3&&(a=3),r.type===n.FLOAT_MAT4&&(a=4),e[o]={type:r.type,location:n.getAttribLocation(t,o),locationSize:a}}return e}function Uo(n){return n!==""}function Nd(n,t){let e=t.numSpotLightShadows+t.numSpotLightMaps-t.numSpotLightShadowsWithMaps;return n.replace(/NUM_SUN_LIGHTS/g,t.numSunLights).replace(/NUM_DIR_LIGHTS/g,t.numDirLights).replace(/NUM_SPOT_LIGHTS/g,t.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,t.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,e).replace(/NUM_RECT_AREA_LIGHTS/g,t.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,t.numPointLights).replace(/NUM_HEMI_LIGHTS/g,t.numHemiLights).replace(/NUM_SUN_LIGHT_SHADOWS/g,t.numSunLightShadows).replace(/NUM_DIR_LIGHT_SHADOWS/g,t.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,t.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,t.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,t.numPointLightShadows).replace(/NUM_LIGHT_PROBE_GRIDS/g,t.numLightProbeGrids)}function Ud(n,t){return n.replace(/NUM_CLIPPING_PLANES/g,t.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,t.numClippingPlanes-t.numClipIntersection)}var py=/^[ \t]*#include +<([\w\d./]+)>/gm;function cu(n){return n.replace(py,my)}function my(n,t){let e=ye[t];if(e===void 0)throw new Error("THREE.WebGLProgram: Can not resolve #include <"+t+">");return cu(e)}var gy=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function Fd(n){return n.replace(gy,_y)}function _y(n,t,e,i){let s="";for(let r=parseInt(t);r<parseInt(e);r++)s+=i.replace(/\[\s*i\s*\]/g,"[ "+r+" ]").replace(/UNROLLED_LOOP_INDEX/g,r);return s}function Od(n){let t=`precision ${n.precision} float;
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
#define LOW_PRECISION`),t}var xy={[wo]:"SHADOWMAP_TYPE_PCF",[dr]:"SHADOWMAP_TYPE_VSM"};function yy(n){return xy[n.shadowMapType]||"SHADOWMAP_TYPE_BASIC"}var vy={[mr]:"ENVMAP_MODE_REFRACTION"};function My(n){return n.envMap===!1?"ENVMAP_MODE_REFLECTION":vy[n.envMapMode]||"ENVMAP_MODE_REFLECTION"}var Sy={[dl]:"ENVMAP_BLENDING_MULTIPLY",[Jf]:"ENVMAP_BLENDING_MIX",[Kf]:"ENVMAP_BLENDING_ADD"};function by(n){return n.envMap===!1?"ENVMAP_BLENDING_NONE":Sy[n.combine]||"ENVMAP_BLENDING_NONE"}function wy(n,t,e,i){let s=n.getContext(),r=e.defines,o=e.vertexShader,a=e.fragmentShader,l=yy(e),c=e.envMapPMREM===!0?"ENVMAP_TYPE_PMREM":"ENVMAP_TYPE_CUBE",h=My(e),d=by(e),u=uy(e),f=fy(r),_=s.createProgram(),b,m,g=e.glslVersion?"#version "+e.glslVersion+`
`:"";e.isRawShaderMaterial?(b=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f].filter(Uo).join(`
`),b.length>0&&(b+=`
`),m=["#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f].filter(Uo).join(`
`),m.length>0&&(m+=`
`)):(b=[Od(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f,e.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",e.batching?"#define USE_BATCHING":"",e.batchingColor?"#define USE_BATCHING_COLOR":"",e.instancing?"#define USE_INSTANCING":"",e.instancingColor?"#define USE_INSTANCING_COLOR":"",e.instancingMorph?"#define USE_INSTANCING_MORPH":"",e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.map?"#define USE_MAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+h:"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.displacementMap?"#define USE_DISPLACEMENTMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.mapUv?"#define MAP_UV "+e.mapUv:"",e.alphaMapUv?"#define ALPHAMAP_UV "+e.alphaMapUv:"",e.lightMapUv?"#define LIGHTMAP_UV "+e.lightMapUv:"",e.aoMapUv?"#define AOMAP_UV "+e.aoMapUv:"",e.emissiveMapUv?"#define EMISSIVEMAP_UV "+e.emissiveMapUv:"",e.bumpMapUv?"#define BUMPMAP_UV "+e.bumpMapUv:"",e.normalMapUv?"#define NORMALMAP_UV "+e.normalMapUv:"",e.displacementMapUv?"#define DISPLACEMENTMAP_UV "+e.displacementMapUv:"",e.metalnessMapUv?"#define METALNESSMAP_UV "+e.metalnessMapUv:"",e.roughnessMapUv?"#define ROUGHNESSMAP_UV "+e.roughnessMapUv:"",e.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+e.anisotropyMapUv:"",e.clearcoatMapUv?"#define CLEARCOATMAP_UV "+e.clearcoatMapUv:"",e.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+e.clearcoatNormalMapUv:"",e.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+e.clearcoatRoughnessMapUv:"",e.diffuseRoughnessMapUv?"#define DIFFUSE_ROUGHNESSMAP_UV "+e.diffuseRoughnessMapUv:"",e.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+e.iridescenceMapUv:"",e.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+e.iridescenceThicknessMapUv:"",e.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+e.sheenColorMapUv:"",e.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+e.sheenRoughnessMapUv:"",e.specularMapUv?"#define SPECULARMAP_UV "+e.specularMapUv:"",e.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+e.specularColorMapUv:"",e.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+e.specularIntensityMapUv:"",e.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+e.transmissionMapUv:"",e.thicknessMapUv?"#define THICKNESSMAP_UV "+e.thicknessMapUv:"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexNormals?"#define HAS_NORMAL":"",e.vertexColors?"#define USE_COLOR":"",e.vertexAlphas?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.flatShading?"#define FLAT_SHADED":"",e.skinning?"#define USE_SKINNING":"",e.morphTargets?"#define USE_MORPHTARGETS":"",e.morphNormals&&e.flatShading===!1?"#define USE_MORPHNORMALS":"",e.morphColors?"#define USE_MORPHCOLORS":"",e.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+e.morphTextureStride:"",e.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+e.morphTargetsCount:"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.sizeAttenuation?"#define USE_SIZEATTENUATION":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(Uo).join(`
`),m=[Od(e),"#define SHADER_TYPE "+e.shaderType,"#define SHADER_NAME "+e.shaderName,f,e.useFog&&e.fog?"#define USE_FOG":"",e.useFog&&e.fogExp2?"#define FOG_EXP2":"",e.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",e.map?"#define USE_MAP":"",e.matcap?"#define USE_MATCAP":"",e.envMap?"#define USE_ENVMAP":"",e.envMap?"#define "+c:"",e.envMap?"#define "+h:"",e.envMap?"#define "+d:"",e.envMapPMREM?"#define ENVMAP_MAX_LOD "+e.envMapMaxLod+".0":"",e.envMapPMREM?"#define ENVMAP_SIZE "+e.envMapSize+".0":"",e.lightMap?"#define USE_LIGHTMAP":"",e.aoMap?"#define USE_AOMAP":"",e.bumpMap?"#define USE_BUMPMAP":"",e.normalMap?"#define USE_NORMALMAP":"",e.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",e.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",e.packedNormalMap?"#define USE_PACKED_NORMALMAP":"",e.emissiveMap?"#define USE_EMISSIVEMAP":"",e.anisotropy?"#define USE_ANISOTROPY":"",e.anisotropyMap?"#define USE_ANISOTROPYMAP":"",e.clearcoat?"#define USE_CLEARCOAT":"",e.clearcoatMap?"#define USE_CLEARCOATMAP":"",e.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",e.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",e.diffuseRoughness?"#define USE_DIFFUSE_ROUGHNESS":"",e.diffuseRoughnessMap?"#define USE_DIFFUSE_ROUGHNESSMAP":"",e.dispersion?"#define USE_DISPERSION":"",e.retroreflection?"#define USE_RETROREFLECTION":"",e.iridescence?"#define USE_IRIDESCENCE":"",e.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",e.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",e.specularMap?"#define USE_SPECULARMAP":"",e.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",e.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",e.roughnessMap?"#define USE_ROUGHNESSMAP":"",e.metalnessMap?"#define USE_METALNESSMAP":"",e.alphaMap?"#define USE_ALPHAMAP":"",e.alphaTest?"#define USE_ALPHATEST":"",e.alphaHash?"#define USE_ALPHAHASH":"",e.sheen?"#define USE_SHEEN":"",e.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",e.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",e.transmission?"#define USE_TRANSMISSION":"",e.transmissionMap?"#define USE_TRANSMISSIONMAP":"",e.thicknessMap?"#define USE_THICKNESSMAP":"",e.vertexTangents&&e.flatShading===!1?"#define USE_TANGENT":"",e.vertexColors||e.instancingColor?"#define USE_COLOR":"",e.vertexAlphas||e.batchingColor?"#define USE_COLOR_ALPHA":"",e.vertexUv1s?"#define USE_UV1":"",e.vertexUv2s?"#define USE_UV2":"",e.vertexUv3s?"#define USE_UV3":"",e.pointsUvs?"#define USE_POINTS_UV":"",e.gradientMap?"#define USE_GRADIENTMAP":"",e.flatShading?"#define FLAT_SHADED":"",e.doubleSided?"#define DOUBLE_SIDED":"",e.flipSided?"#define FLIP_SIDED":"",e.shadowMapEnabled?"#define USE_SHADOWMAP":"",e.shadowMapEnabled?"#define "+l:"",e.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",e.numLightProbes>0?"#define USE_LIGHT_PROBES":"",e.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",e.decodeVideoTextureEmissive?"#define DECODE_VIDEO_TEXTURE_EMISSIVE":"",e.logarithmicDepthBuffer?"#define USE_LOGARITHMIC_DEPTH_BUFFER":"",e.reversedDepthBuffer?"#define USE_REVERSED_DEPTH_BUFFER":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",e.toneMapping!==ai?"#define TONE_MAPPING":"",e.toneMapping!==ai?ye.tonemapping_pars_fragment:"",e.toneMapping!==ai?cy("toneMapping",e.toneMapping):"",e.dithering?"#define DITHERING":"",e.opaque?"#define OPAQUE":"",ye.colorspace_pars_fragment,ay("linearToOutputTexel",e.outputColorSpace),hy(),e.useDepthPacking?"#define DEPTH_PACKING "+e.depthPacking:"",`
`].filter(Uo).join(`
`)),o=cu(o),o=Nd(o,e),o=Ud(o,e),a=cu(a),a=Nd(a,e),a=Ud(a,e),o=Fd(o),a=Fd(a),e.isRawShaderMaterial!==!0&&(g=`#version 300 es
`,b=[u,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+b,m=["#define varying in",e.glslVersion===Xh?"":"layout(location = 0) out highp vec4 pc_fragColor;",e.glslVersion===Xh?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+m);let x=g+b+o,M=g+m+a,v=Id(s,s.VERTEX_SHADER,x),R=Id(s,s.FRAGMENT_SHADER,M);s.attachShader(_,v),s.attachShader(_,R),e.index0AttributeName!==void 0?s.bindAttribLocation(_,0,e.index0AttributeName):e.hasPositionAttribute===!0&&s.bindAttribLocation(_,0,"position"),s.linkProgram(_);function w(A){if(n.debug.checkShaderErrors){let C=s.getProgramInfoLog(_)||"",F=s.getShaderInfoLog(v)||"",H=s.getShaderInfoLog(R)||"",L=C.trim(),O=F.trim(),G=H.trim(),U=!0,X=!0;if(s.getProgramParameter(_,s.LINK_STATUS)===!1)if(U=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(s,_,v,R);else{let B=Dd(s,v,"vertex"),W=Dd(s,R,"fragment");le("WebGLProgram: Shader Error "+s.getError()+" - VALIDATE_STATUS "+s.getProgramParameter(_,s.VALIDATE_STATUS)+`

Material Name: `+A.name+`
Material Type: `+A.type+`

Program Info Log: `+L+`
`+B+`
`+W)}else L!==""?oe("WebGLProgram: Program Info Log:",L):(O===""||G==="")&&(X=!1);X&&(A.diagnostics={runnable:U,programLog:L,vertexShader:{log:O,prefix:b},fragmentShader:{log:G,prefix:m}})}s.deleteShader(v),s.deleteShader(R),p=new xr(s,_),y=dy(s,_)}let p;this.getUniforms=function(){return p===void 0&&w(this),p};let y;this.getAttributes=function(){return y===void 0&&w(this),y};let E=e.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return E===!1&&(E=s.getProgramParameter(_,iy)),E},this.destroy=function(){i.releaseStatesOfProgram(this),s.deleteProgram(_),this.program=void 0},this.type=e.shaderType,this.name=e.shaderName,this.id=sy++,this.cacheKey=t,this.usedTimes=1,this.program=_,this.vertexShader=v,this.fragmentShader=R,this}var Ty=0,hu=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(t,e,i){let s=this._getShaderCacheForMaterial(t);return s.has(e)===!1&&(s.add(e),e.usedTimes++),s.has(i)===!1&&(s.add(i),i.usedTimes++),this}remove(t){let e=this.materialCache.get(t);for(let i of e)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(t),this}getVertexShaderStage(t){return this._getShaderStage(t.vertexShader)}getFragmentShaderStage(t){return this._getShaderStage(t.fragmentShader)}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(t){let e=this.materialCache,i=e.get(t);return i===void 0&&(i=new Set,e.set(t,i)),i}_getShaderStage(t){let e=this.shaderCache,i=e.get(t);return i===void 0&&(i=new uu(t),e.set(t,i)),i}},uu=class{constructor(t){this.id=Ty++,this.code=t,this.usedTimes=0}};function Ey(n){return n===ns||n===Io||n===Lo}function Ay(n,t,e,i,s,r){let o=new lr,a=new hu,l=new Set,c=[],h=new Map,d=i.logarithmicDepthBuffer,u={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distance",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function f(p){return l.add(p),p===0?"uv":`uv${p}`}function _(p,y,E,A,C,F){let H=A.fog,L=C.geometry,O=p.isMeshStandardMaterial||p.isMeshLambertMaterial||p.isMeshPhongMaterial?A.environment:null,G=p.isMeshStandardMaterial||p.isMeshLambertMaterial&&!p.envMap||p.isMeshPhongMaterial&&!p.envMap,U=t.get(p.envMap||O,G),X=u[p.type],B=i.precision;p.precision!==null&&(B=i.getMaxPrecision(p.precision),B!==p.precision&&oe("WebGLProgram.getParameters:",p.precision,"not supported, using",B,"instead."));let W=L.morphAttributes.position||L.morphAttributes.normal||L.morphAttributes.color,j=W!==void 0?W.length:0,dt=0;L.morphAttributes.position!==void 0&&(dt=1),L.morphAttributes.normal!==void 0&&(dt=2),L.morphAttributes.color!==void 0&&(dt=3);let It,Z,vt,Ut;if(X){let Dt=ci[X];It=Dt.vertexShader,Z=Dt.fragmentShader}else{It=p.vertexShader,Z=p.fragmentShader;let Dt=a.getVertexShaderStage(p),Se=a.getFragmentShaderStage(p);a.update(p,Dt,Se),vt=Dt.id,Ut=Se.id}let Ft=n.getRenderTarget(),Ct=n.state.buffers.depth.getReversed(),Wt=C.isInstancedMesh===!0,ve=C.isBatchedMesh===!0,Jt=!!p.map,ce=!!p.matcap,fe=!!U,ct=fe&&U.isPMREMTexture===!0,bt=!!p.aoMap,_t=!!p.lightMap,Ot=!!p.bumpMap&&p.wireframe===!1,At=!!p.normalMap,he=!!p.displacementMap,Gt=!!p.emissiveMap,de=!!p.metalnessMap,Xt=!!p.roughnessMap,Kt=p.anisotropy>0,z=p.clearcoat>0,Ne=p.diffuseRoughness>0,ee=p.dispersion>0,Re=p.retroreflectivity>0,Lt=p.iridescence>0,Ce=p.sheen>0,te=p.transmission>0,qt=Kt&&!!p.anisotropyMap,I=z&&!!p.clearcoatMap,S=z&&!!p.clearcoatNormalMap,$=z&&!!p.clearcoatRoughnessMap,pt=Ne&&!!p.diffuseRoughnessMap,lt=Lt&&!!p.iridescenceMap,Tt=Lt&&!!p.iridescenceThicknessMap,Pt=Ce&&!!p.sheenColorMap,ot=Ce&&!!p.sheenRoughnessMap,at=!!p.specularMap,Et=!!p.specularColorMap,P=!!p.specularIntensityMap,tt=te&&!!p.transmissionMap,nt=te&&!!p.thicknessMap,Mt=!!p.gradientMap,St=!!p.alphaMap,ft=p.alphaTest>0,$t=!!p.alphaHash,se=!!p.extensions,xt=ai;p.toneMapped&&(Ft===null||Ft.isXRRenderTarget===!0)&&(xt=n.toneMapping);let zt=ct?U.isCompressedCubeTexture?U.image[0].mipmaps:U.mipmaps:null,ue={shaderID:X,shaderType:p.type,shaderName:p.name,vertexShader:It,fragmentShader:Z,defines:p.defines,customVertexShaderID:vt,customFragmentShaderID:Ut,isRawShaderMaterial:p.isRawShaderMaterial===!0,glslVersion:p.glslVersion,precision:B,batching:ve,batchingColor:ve&&C._colorsTexture!==null,instancing:Wt,instancingColor:Wt&&C.instanceColor!==null,instancingMorph:Wt&&C.morphTexture!==null,outputColorSpace:Ft===null?n.outputColorSpace:Ft.isXRRenderTarget===!0?Ft.texture.colorSpace:be.workingColorSpace,alphaToCoverage:!!p.alphaToCoverage,map:Jt,matcap:ce,envMap:fe,envMapMode:fe&&U.mapping,envMapPMREM:ct,envMapMaxLod:ct?zt.length-1:null,envMapSize:ct?zt[0].width:null,aoMap:bt,lightMap:_t,bumpMap:Ot,normalMap:At,displacementMap:he,emissiveMap:Gt,normalMapObjectSpace:At&&p.normalMapType===td,normalMapTangentSpace:At&&p.normalMapType===Do,packedNormalMap:At&&p.normalMapType===Do&&Ey(p.normalMap.format),metalnessMap:de,roughnessMap:Xt,anisotropy:Kt,anisotropyMap:qt,clearcoat:z,clearcoatMap:I,clearcoatNormalMap:S,clearcoatRoughnessMap:$,diffuseRoughness:Ne,diffuseRoughnessMap:pt,dispersion:ee,retroreflection:Re,iridescence:Lt,iridescenceMap:lt,iridescenceThicknessMap:Tt,sheen:Ce,sheenColorMap:Pt,sheenRoughnessMap:ot,specularMap:at,specularColorMap:Et,specularIntensityMap:P,transmission:te,transmissionMap:tt,thicknessMap:nt,gradientMap:Mt,opaque:p.transparent===!1&&p.blending===pr&&p.alphaToCoverage===!1,alphaMap:St,alphaTest:ft,alphaHash:$t,combine:p.combine,mapUv:Jt&&f(p.map.channel),aoMapUv:bt&&f(p.aoMap.channel),lightMapUv:_t&&f(p.lightMap.channel),bumpMapUv:Ot&&f(p.bumpMap.channel),normalMapUv:At&&f(p.normalMap.channel),displacementMapUv:he&&f(p.displacementMap.channel),emissiveMapUv:Gt&&f(p.emissiveMap.channel),metalnessMapUv:de&&f(p.metalnessMap.channel),roughnessMapUv:Xt&&f(p.roughnessMap.channel),anisotropyMapUv:qt&&f(p.anisotropyMap.channel),clearcoatMapUv:I&&f(p.clearcoatMap.channel),clearcoatNormalMapUv:S&&f(p.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:$&&f(p.clearcoatRoughnessMap.channel),diffuseRoughnessMapUv:pt&&f(p.diffuseRoughnessMap.channel),iridescenceMapUv:lt&&f(p.iridescenceMap.channel),iridescenceThicknessMapUv:Tt&&f(p.iridescenceThicknessMap.channel),sheenColorMapUv:Pt&&f(p.sheenColorMap.channel),sheenRoughnessMapUv:ot&&f(p.sheenRoughnessMap.channel),specularMapUv:at&&f(p.specularMap.channel),specularColorMapUv:Et&&f(p.specularColorMap.channel),specularIntensityMapUv:P&&f(p.specularIntensityMap.channel),transmissionMapUv:tt&&f(p.transmissionMap.channel),thicknessMapUv:nt&&f(p.thicknessMap.channel),alphaMapUv:St&&f(p.alphaMap.channel),vertexTangents:!!L.attributes.tangent&&(At||Kt),vertexNormals:!!L.attributes.normal,vertexColors:p.vertexColors,vertexAlphas:p.vertexColors===!0&&!!L.attributes.color&&L.attributes.color.itemSize===4,pointsUvs:C.isPoints===!0&&!!L.attributes.uv&&(Jt||St),fog:!!H,useFog:p.fog===!0,fogExp2:!!H&&H.isFogExp2,flatShading:p.wireframe===!1&&(p.flatShading===!0||L.attributes.normal===void 0&&At===!1&&(p.isMeshLambertMaterial||p.isMeshPhongMaterial||p.isMeshStandardMaterial||p.isMeshPhysicalMaterial)),sizeAttenuation:p.sizeAttenuation===!0,logarithmicDepthBuffer:d,reversedDepthBuffer:Ct,skinning:C.isSkinnedMesh===!0,hasPositionAttribute:L.attributes.position!==void 0,morphTargets:L.morphAttributes.position!==void 0,morphNormals:L.morphAttributes.normal!==void 0,morphColors:L.morphAttributes.color!==void 0,morphTargetsCount:j,morphTextureStride:dt,numSunLights:y.sun.length,numDirLights:y.directional.length,numPointLights:y.point.length,numSpotLights:y.spot.length,numSpotLightMaps:y.spotLightMap.length,numRectAreaLights:y.rectArea.length,numHemiLights:y.hemi.length,numSunLightShadows:y.sunShadowMap.length,numDirLightShadows:y.directionalShadowMap.length,numPointLightShadows:y.pointShadowMap.length,numSpotLightShadows:y.spotShadowMap.length,numSpotLightShadowsWithMaps:y.numSpotLightShadowsWithMaps,numLightProbes:y.numLightProbes,numLightProbeGrids:F.filter(Dt=>Dt.texture!==null).length,numClippingPlanes:r.numPlanes,numClipIntersection:r.numIntersection,dithering:p.dithering,shadowMapEnabled:n.shadowMap.enabled&&E.length>0,shadowMapType:n.shadowMap.type,toneMapping:xt,decodeVideoTexture:Jt&&p.map.isVideoTexture===!0&&be.getTransfer(p.map.colorSpace)===De,decodeVideoTextureEmissive:Gt&&p.emissiveMap.isVideoTexture===!0&&be.getTransfer(p.emissiveMap.colorSpace)===De,premultipliedAlpha:p.premultipliedAlpha,doubleSided:p.side===vn,flipSided:p.side===ln,useDepthPacking:p.depthPacking>=0,depthPacking:p.depthPacking||0,index0AttributeName:p.index0AttributeName,extensionClipCullDistance:se&&p.extensions.clipCullDistance===!0&&e.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(se&&p.extensions.multiDraw===!0||ve)&&e.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:e.has("KHR_parallel_shader_compile"),customProgramCacheKey:p.customProgramCacheKey()};return ue.vertexUv1s=l.has(1),ue.vertexUv2s=l.has(2),ue.vertexUv3s=l.has(3),l.clear(),ue}function b(p){let y=[];if(p.shaderID?y.push(p.shaderID):(y.push(p.customVertexShaderID),y.push(p.customFragmentShaderID)),p.defines!==void 0)for(let E in p.defines)y.push(E),y.push(p.defines[E]);return p.isRawShaderMaterial===!1&&(m(y,p),g(y,p),y.push(n.outputColorSpace)),y.push(p.customProgramCacheKey),y.join()}function m(p,y){p.push(y.precision),p.push(y.outputColorSpace),p.push(y.envMapMode),p.push(y.envMapPMREM),p.push(y.envMapMaxLod),p.push(y.envMapSize),p.push(y.mapUv),p.push(y.alphaMapUv),p.push(y.lightMapUv),p.push(y.aoMapUv),p.push(y.bumpMapUv),p.push(y.normalMapUv),p.push(y.displacementMapUv),p.push(y.emissiveMapUv),p.push(y.metalnessMapUv),p.push(y.roughnessMapUv),p.push(y.anisotropyMapUv),p.push(y.clearcoatMapUv),p.push(y.clearcoatNormalMapUv),p.push(y.clearcoatRoughnessMapUv),p.push(y.diffuseRoughnessMapUv),p.push(y.iridescenceMapUv),p.push(y.iridescenceThicknessMapUv),p.push(y.sheenColorMapUv),p.push(y.sheenRoughnessMapUv),p.push(y.specularMapUv),p.push(y.specularColorMapUv),p.push(y.specularIntensityMapUv),p.push(y.transmissionMapUv),p.push(y.thicknessMapUv),p.push(y.combine),p.push(y.fogExp2),p.push(y.sizeAttenuation),p.push(y.morphTargetsCount),p.push(y.numSunLights),p.push(y.numDirLights),p.push(y.numPointLights),p.push(y.numSpotLights),p.push(y.numSpotLightMaps),p.push(y.numHemiLights),p.push(y.numRectAreaLights),p.push(y.numSunLightShadows),p.push(y.numDirLightShadows),p.push(y.numPointLightShadows),p.push(y.numSpotLightShadows),p.push(y.numSpotLightShadowsWithMaps),p.push(y.numLightProbes),p.push(y.numLightProbeGrids),p.push(y.shadowMapType),p.push(y.toneMapping),p.push(y.numClippingPlanes),p.push(y.numClipIntersection),p.push(y.depthPacking)}function g(p,y){o.disableAll(),y.instancing&&o.enable(0),y.instancingColor&&o.enable(1),y.instancingMorph&&o.enable(2),y.matcap&&o.enable(3),y.envMap&&o.enable(4),y.normalMapObjectSpace&&o.enable(5),y.normalMapTangentSpace&&o.enable(6),y.clearcoat&&o.enable(7),y.iridescence&&o.enable(8),y.alphaTest&&o.enable(9),y.vertexColors&&o.enable(10),y.vertexAlphas&&o.enable(11),y.vertexUv1s&&o.enable(12),y.vertexUv2s&&o.enable(13),y.vertexUv3s&&o.enable(14),y.vertexTangents&&o.enable(15),y.anisotropy&&o.enable(16),y.alphaHash&&o.enable(17),y.batching&&o.enable(18),y.dispersion&&o.enable(19),y.retroreflection&&o.enable(24),y.diffuseRoughness&&o.enable(25),y.batchingColor&&o.enable(20),y.gradientMap&&o.enable(21),y.packedNormalMap&&o.enable(22),y.vertexNormals&&o.enable(23),p.push(o.mask),o.disableAll(),y.fog&&o.enable(0),y.useFog&&o.enable(1),y.flatShading&&o.enable(2),y.logarithmicDepthBuffer&&o.enable(3),y.reversedDepthBuffer&&o.enable(4),y.skinning&&o.enable(5),y.morphTargets&&o.enable(6),y.morphNormals&&o.enable(7),y.morphColors&&o.enable(8),y.premultipliedAlpha&&o.enable(9),y.shadowMapEnabled&&o.enable(10),y.doubleSided&&o.enable(11),y.flipSided&&o.enable(12),y.useDepthPacking&&o.enable(13),y.dithering&&o.enable(14),y.transmission&&o.enable(15),y.sheen&&o.enable(16),y.opaque&&o.enable(17),y.pointsUvs&&o.enable(18),y.decodeVideoTexture&&o.enable(19),y.decodeVideoTextureEmissive&&o.enable(20),y.alphaToCoverage&&o.enable(21),y.numLightProbeGrids>0&&o.enable(22),y.hasPositionAttribute&&o.enable(23),p.push(o.mask)}function x(p){let y=u[p.type],E;if(y){let A=ci[y];E=xd.clone(A.uniforms)}else E=p.uniforms;return E}function M(p,y){let E=h.get(y);return E!==void 0?++E.usedTimes:(E=new wy(n,y,p,s),c.push(E),h.set(y,E)),E}function v(p){if(--p.usedTimes===0){let y=c.indexOf(p);c[y]=c[c.length-1],c.pop(),h.delete(p.cacheKey),p.destroy()}}function R(p){a.remove(p)}function w(){a.dispose()}return{getParameters:_,getProgramCacheKey:b,getUniforms:x,acquireProgram:M,releaseProgram:v,releaseShaderCache:R,programs:c,dispose:w}}function Ry(){let n=new WeakMap;function t(o){return n.has(o)}function e(o){let a=n.get(o);return a===void 0&&(a={},n.set(o,a)),a}function i(o){n.delete(o)}function s(o,a,l){n.get(o)[a]=l}function r(){n=new WeakMap}return{has:t,get:e,remove:i,update:s,dispose:r}}function Cy(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.material.id!==t.material.id?n.material.id-t.material.id:n.materialVariant!==t.materialVariant?n.materialVariant-t.materialVariant:n.z!==t.z?n.z-t.z:n.id-t.id}function Bd(n,t){return n.groupOrder!==t.groupOrder?n.groupOrder-t.groupOrder:n.renderOrder!==t.renderOrder?n.renderOrder-t.renderOrder:n.z!==t.z?t.z-n.z:n.id-t.id}function kd(){let n=[],t=0,e=[],i=[],s=[];function r(){t=0,e.length=0,i.length=0,s.length=0}function o(u){let f=0;return u.isInstancedMesh&&(f+=2),u.isSkinnedMesh&&(f+=1),f}function a(u,f,_,b,m,g){let x=n[t];return x===void 0?(x={id:u.id,object:u,geometry:f,material:_,materialVariant:o(u),groupOrder:b,renderOrder:u.renderOrder,z:m,group:g},n[t]=x):(x.id=u.id,x.object=u,x.geometry=f,x.material=_,x.materialVariant=o(u),x.groupOrder=b,x.renderOrder=u.renderOrder,x.z=m,x.group=g),t++,x}function l(u,f,_,b,m,g,x){x.reversedDepth===!0&&(m=-m);let M=a(u,f,_,b,m,g);_.transmission>0?i.push(M):_.transparent===!0?s.push(M):e.push(M)}function c(u,f,_,b,m,g){let x=a(u,f,_,b,m,g);_.transmission>0?i.unshift(x):_.transparent===!0?s.unshift(x):e.unshift(x)}function h(u,f){e.length>1&&e.sort(u||Cy),i.length>1&&i.sort(f||Bd),s.length>1&&s.sort(f||Bd)}function d(){for(let u=t,f=n.length;u<f;u++){let _=n[u];if(_.id===null)break;_.id=null,_.object=null,_.geometry=null,_.material=null,_.group=null}}return{opaque:e,transmissive:i,transparent:s,init:r,push:l,unshift:c,finish:d,sort:h}}function Py(){let n=new WeakMap;function t(i,s){let r=n.get(i),o;return r===void 0?(o=new kd,n.set(i,[o])):s>=r.length?(o=new kd,r.push(o)):o=r[s],o}function e(){n=new WeakMap}return{get:t,dispose:e}}function Iy(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={direction:new Y,color:new ge};break;case"SpotLight":e={position:new Y,direction:new Y,color:new ge,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":e={position:new Y,color:new ge,distance:0,decay:0};break;case"HemisphereLight":e={direction:new Y,skyColor:new ge,groundColor:new ge};break;case"RectAreaLight":e={color:new ge,position:new Y,halfWidth:new Y,halfHeight:new Y};break}return n[t.id]=e,e}}}function Ly(){let n={};return{get:function(t){if(n[t.id]!==void 0)return n[t.id];let e;switch(t.type){case"SunLight":case"DirectionalLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new wt};break;case"SpotLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new wt};break;case"PointLight":e={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new wt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[t.id]=e,e}}}var Dy=0;function Ny(n,t){return(t.castShadow?2:0)-(n.castShadow?2:0)+(t.map?1:0)-(n.map?1:0)}function Uy(n){let t=new Iy,e=Ly(),i={version:0,hash:{sunLength:-1,directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numSunShadows:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],sun:[],sunShadow:[],sunShadowMap:[],sunShadowMatrix:[],sunShadowCascade:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let c=0;c<9;c++)i.probe.push(new Y);let s=new Y,r=new Ue,o=new Ue;function a(c){let h=0,d=0,u=0;for(let F=0;F<9;F++)i.probe[F].set(0,0,0);let f=0,_=0,b=0,m=0,g=0,x=0,M=0,v=0,R=0,w=0,p=0,y=0,E=0,A=0;c.sort(Ny);for(let F=0,H=c.length;F<H;F++){let L=c[F],O=L.color,G=L.intensity,U=L.distance,X=null;if(L.shadow&&L.shadow.map&&(L.shadow.map.texture.format===ns?X=L.shadow.map.texture:X=L.shadow.map.depthTexture||L.shadow.map.texture),L.isAmbientLight)h+=O.r*G,d+=O.g*G,u+=O.b*G;else if(L.isLightProbe){for(let B=0;B<9;B++)i.probe[B].addScaledVector(L.sh.coefficients[B],G);A++}else if(L.isSunLight){let B=t.get(L);if(B.color.copy(L.color).multiplyScalar(L.intensity),L.castShadow){let W=L.shadow,j=e.get(L);j.shadowIntensity=W.intensity,j.shadowBias=W.bias,j.shadowNormalBias=W.normalBias,j.shadowRadius=W.radius,j.shadowMapSize.copy(W.mapSize).multiply(W.getFrameExtents()),i.sunShadow[_]=j,i.sunShadowMap[_]=X;let dt=W.getViewportCount();for(let It=0;It<dt;It++)i.sunShadowMatrix[b+It]=W.getMatrix(It),i.sunShadowCascade[b+It]=W._cascadeData[It];b+=dt,_++}i.sun[f]=B,f++}else if(L.isDirectionalLight){let B=t.get(L);if(B.color.copy(L.color).multiplyScalar(L.intensity),L.castShadow){let W=L.shadow,j=e.get(L);j.shadowIntensity=W.intensity,j.shadowBias=W.bias,j.shadowNormalBias=W.normalBias,j.shadowRadius=W.radius,j.shadowMapSize=W.mapSize,i.directionalShadow[m]=j,i.directionalShadowMap[m]=X,i.directionalShadowMatrix[m]=L.shadow.matrix,R++}i.directional[m]=B,m++}else if(L.isSpotLight){let B=t.get(L);B.position.setFromMatrixPosition(L.matrixWorld),B.color.copy(O).multiplyScalar(G),B.distance=U,B.coneCos=Math.cos(L.angle),B.penumbraCos=Math.cos(L.angle*(1-L.penumbra)),B.decay=L.decay,i.spot[x]=B;let W=L.shadow;if(L.map&&(i.spotLightMap[y]=L.map,y++,W.updateMatrices(L),L.castShadow&&E++),i.spotLightMatrix[x]=W.matrix,L.castShadow){let j=e.get(L);j.shadowIntensity=W.intensity,j.shadowBias=W.bias,j.shadowNormalBias=W.normalBias,j.shadowRadius=W.radius,j.shadowMapSize=W.mapSize,i.spotShadow[x]=j,i.spotShadowMap[x]=X,p++}x++}else if(L.isRectAreaLight){let B=t.get(L);B.color.copy(O).multiplyScalar(G),B.halfWidth.set(L.width*.5,0,0),B.halfHeight.set(0,L.height*.5,0),i.rectArea[M]=B,M++}else if(L.isPointLight){let B=t.get(L);if(B.color.copy(L.color).multiplyScalar(L.intensity),B.distance=L.distance,B.decay=L.decay,L.castShadow){let W=L.shadow,j=e.get(L);j.shadowIntensity=W.intensity,j.shadowBias=W.bias,j.shadowNormalBias=W.normalBias,j.shadowRadius=W.radius,j.shadowMapSize=W.mapSize,j.shadowCameraNear=W.camera.near,j.shadowCameraFar=W.camera.far,i.pointShadow[g]=j,i.pointShadowMap[g]=X,i.pointShadowMatrix[g]=L.shadow.matrix,w++}i.point[g]=B,g++}else if(L.isHemisphereLight){let B=t.get(L);B.skyColor.copy(L.color).multiplyScalar(G),B.groundColor.copy(L.groundColor).multiplyScalar(G),i.hemi[v]=B,v++}}M>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=kt.LTC_FLOAT_1,i.rectAreaLTC2=kt.LTC_FLOAT_2):(i.rectAreaLTC1=kt.LTC_HALF_1,i.rectAreaLTC2=kt.LTC_HALF_2)),i.ambient[0]=h,i.ambient[1]=d,i.ambient[2]=u;let C=i.hash;(C.sunLength!==f||C.directionalLength!==m||C.pointLength!==g||C.spotLength!==x||C.rectAreaLength!==M||C.hemiLength!==v||C.numSunShadows!==_||C.numDirectionalShadows!==R||C.numPointShadows!==w||C.numSpotShadows!==p||C.numSpotMaps!==y||C.numLightProbes!==A)&&(i.sun.length=f,i.directional.length=m,i.spot.length=x,i.rectArea.length=M,i.point.length=g,i.hemi.length=v,i.sunShadow.length=_,i.sunShadowMap.length=_,i.sunShadowMatrix.length=b,i.sunShadowCascade.length=b,i.directionalShadow.length=R,i.directionalShadowMap.length=R,i.directionalShadowMatrix.length=R,i.pointShadow.length=w,i.pointShadowMap.length=w,i.pointShadowMatrix.length=w,i.spotShadow.length=p,i.spotShadowMap.length=p,i.spotLightMatrix.length=p+y-E,i.spotLightMap.length=y,i.numSpotLightShadowsWithMaps=E,i.numLightProbes=A,C.sunLength=f,C.directionalLength=m,C.pointLength=g,C.spotLength=x,C.rectAreaLength=M,C.hemiLength=v,C.numSunShadows=_,C.numDirectionalShadows=R,C.numPointShadows=w,C.numSpotShadows=p,C.numSpotMaps=y,C.numLightProbes=A,i.version=Dy++)}function l(c,h){let d=0,u=0,f=0,_=0,b=0,m=0,g=h.matrixWorldInverse;for(let x=0,M=c.length;x<M;x++){let v=c[x];if(v.isSunLight){let R=i.sun[d];R.direction.setFromMatrixPosition(v.matrixWorld),R.direction.transformDirection(g),d++}else if(v.isDirectionalLight){let R=i.directional[u];R.direction.setFromMatrixPosition(v.matrixWorld),s.setFromMatrixPosition(v.target.matrixWorld),R.direction.sub(s),R.direction.transformDirection(g),u++}else if(v.isSpotLight){let R=i.spot[_];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),R.direction.setFromMatrixPosition(v.matrixWorld),s.setFromMatrixPosition(v.target.matrixWorld),R.direction.sub(s),R.direction.transformDirection(g),_++}else if(v.isRectAreaLight){let R=i.rectArea[b];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),o.identity(),r.copy(v.matrixWorld),r.premultiply(g),o.extractRotation(r),R.halfWidth.set(v.width*.5,0,0),R.halfHeight.set(0,v.height*.5,0),R.halfWidth.applyMatrix4(o),R.halfHeight.applyMatrix4(o),b++}else if(v.isPointLight){let R=i.point[f];R.position.setFromMatrixPosition(v.matrixWorld),R.position.applyMatrix4(g),f++}else if(v.isHemisphereLight){let R=i.hemi[m];R.direction.setFromMatrixPosition(v.matrixWorld),R.direction.transformDirection(g),m++}}}return{setup:a,setupView:l,state:i}}function zd(n){let t=new Uy(n),e=[],i=[],s=[];function r(d){h.camera=d,e.length=0,i.length=0,s.length=0}function o(d){d.isLightProbeGrid?s.push(d):e.push(d)}function a(d){i.push(d)}function l(){t.setup(e),s.sort((d,u)=>d.priority-u.priority||d.id-u.id)}function c(d){t.setupView(e,d)}let h={lightsArray:e,shadowsArray:i,lightProbeGridArray:s,camera:null,lights:t,transmissionRenderTarget:{},textureUnits:0};return{init:r,state:h,setupLights:l,setupLightsView:c,pushLight:o,pushShadow:a}}function Fy(n){let t=new WeakMap;function e(s,r=0){let o=t.get(s),a;return o===void 0?(a=new zd(n),t.set(s,[a])):r>=o.length?(a=new zd(n),o.push(a)):a=o[r],a}function i(){t=new WeakMap}return{get:e,dispose:i}}var Oy=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,By=`uniform sampler2D shadow_pass;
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
}`,ky=[new Y(1,0,0),new Y(-1,0,0),new Y(0,1,0),new Y(0,-1,0),new Y(0,0,1),new Y(0,0,-1)],zy=[new Y(0,-1,0),new Y(0,-1,0),new Y(0,0,1),new Y(0,0,-1),new Y(0,-1,0),new Y(0,-1,0)],Hd=new Ue,No=new Y,ru=new Y;function Hy(n,t,e){let i=new Zi,s=new wt,r=new wt,o=new Ge,a=new ja,l=new tl,c={},h=e.maxTextureSize,d={[es]:ln,[ln]:es,[vn]:vn},u=new zn({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new wt},radius:{value:4}},vertexShader:Oy,fragmentShader:By}),f=u.clone();f.defines.HORIZONTAL_PASS=1;let _=new an;_.setAttribute("position",new qn(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let b=new Te(_,u),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=wo;let g=this.type;this.render=function(w,p,y){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||w.length===0)return;this.type===If&&(oe("WebGLShadowMap: PCFSoftShadowMap has been removed. Using PCFShadowMap instead."),this.type=wo);let E=n.getRenderTarget(),A=n.getActiveCubeFace(),C=n.getActiveMipmapLevel(),F=n.state;F.setBlending(Ts),F.buffers.depth.getReversed()===!0?F.buffers.color.setClear(0,0,0,0):F.buffers.color.setClear(1,1,1,1),F.buffers.depth.setTest(!0),F.setScissorTest(!1);let H=g!==this.type;H&&p.traverse(function(L){L.material&&(Array.isArray(L.material)?L.material.forEach(O=>O.needsUpdate=!0):L.material.needsUpdate=!0)});for(let L=0,O=w.length;L<O;L++){let G=w[L],U=G.shadow;if(U===void 0){oe("WebGLShadowMap:",G,"has no shadow.");continue}if(U.autoUpdate===!1&&U.needsUpdate===!1)continue;s.copy(U.mapSize);let X=U.getFrameExtents();s.multiply(X),r.copy(U.mapSize),(s.x>h||s.y>h)&&(s.x>h&&(r.x=Math.floor(h/X.x),s.x=r.x*X.x,U.mapSize.x=r.x),s.y>h&&(r.y=Math.floor(h/X.y),s.y=r.y*X.y,U.mapSize.y=r.y));let B=n.state.buffers.depth.getReversed();if(U.camera._reversedDepth=B,U.map===null||H===!0){if(U.map!==null&&(U.map.depthTexture!==null&&(U.map.depthTexture.dispose(),U.map.depthTexture=null),U.map.dispose()),this.type===dr){if(G.isPointLight){oe("WebGLShadowMap: VSM shadow maps are not supported for PointLights. Use PCF or BasicShadowMap instead.");continue}U.map=new An(s.x,s.y,{format:ns,type:Zn,minFilter:_n,magFilter:_n,generateMipmaps:!1}),U.map.texture.name=G.name+".shadowMap",U.map.depthTexture=new Ei(s.x,s.y,Hn),U.map.depthTexture.name=G.name+".shadowMapDepth",U.map.depthTexture.format=bi,U.map.depthTexture.compareFunction=null,U.map.depthTexture.minFilter=qe,U.map.depthTexture.magFilter=qe}else G.isPointLight?(U.map=new Fo(s.x),U.map.depthTexture=new eo(s.x,$n)):(U.map=new An(s.x,s.y),U.map.depthTexture=new Ei(s.x,s.y,$n)),U.map.depthTexture.name=G.name+".shadowMap",U.map.depthTexture.format=bi,this.type===wo?(U.map.depthTexture.compareFunction=B?Vh:Gh,U.map.depthTexture.minFilter=_n,U.map.depthTexture.magFilter=_n):(U.map.depthTexture.compareFunction=null,U.map.depthTexture.minFilter=qe,U.map.depthTexture.magFilter=qe);U.camera.updateProjectionMatrix()}U.map.isWebGLCubeRenderTarget!==!0&&(U.map.width!==s.x||U.map.height!==s.y)&&U.map.setSize(s.x,s.y);let W=U.map.isWebGLCubeRenderTarget?6:U.getViewportCount();G.isPointLight!==!0&&U.updateMatrices(G,y);let j=(U.camera.layers.mask&4294967294)!==0?U.camera.layers:y.layers;for(let dt=0;dt<W;dt++){let It=U.getCamera(dt);if(G.isPointLight){let Z=U.camera,vt=U.matrix,Ut=G.distance||Z.far;Ut!==Z.far&&(Z.far=Ut,Z.updateProjectionMatrix()),No.setFromMatrixPosition(G.matrixWorld),Z.position.copy(No),ru.copy(Z.position),ru.add(ky[dt]),Z.up.copy(zy[dt]),Z.lookAt(ru),Z.updateMatrixWorld(),vt.makeTranslation(-No.x,-No.y,-No.z),Hd.multiplyMatrices(Z.projectionMatrix,Z.matrixWorldInverse),U._frustum.setFromProjectionMatrix(Hd,Z.coordinateSystem,Z.reversedDepth)}if(U.map.isWebGLCubeRenderTarget)n.setRenderTarget(U.map,dt),n.clear();else{dt===0&&(n.setRenderTarget(U.map),n.clear());let Z=U.getViewport(dt);o.set(r.x*Z.x,r.y*Z.y,r.x*Z.z,r.y*Z.w),F.viewport(o)}i=U.getFrustum(dt),v(p,y,It,G,j,this.type)}U.isPointLightShadow!==!0&&this.type===dr&&x(U,y),U.needsUpdate=!1}g=this.type,m.needsUpdate=!1,n.setRenderTarget(E,A,C)};function x(w,p){let y=t.update(b);u.defines.VSM_SAMPLES!==w.blurSamples&&(u.defines.VSM_SAMPLES=w.blurSamples,f.defines.VSM_SAMPLES=w.blurSamples,u.needsUpdate=!0,f.needsUpdate=!0),w.mapPass===null?w.mapPass=new An(s.x,s.y,{format:ns,type:Zn}):(w.mapPass.width!==w.map.width||w.mapPass.height!==w.map.height)&&w.mapPass.setSize(w.map.width,w.map.height),u.uniforms.shadow_pass.value=w.map.depthTexture,u.uniforms.resolution.value.set(w.map.width,w.map.height),u.uniforms.radius.value=w.radius,n.setRenderTarget(w.mapPass),n.clear(),n.renderBufferDirect(p,null,y,u,b,null),f.uniforms.shadow_pass.value=w.mapPass.texture,f.uniforms.resolution.value.set(w.map.width,w.map.height),f.uniforms.radius.value=w.radius,n.setRenderTarget(w.map),n.clear(),n.renderBufferDirect(p,null,y,f,b,null)}function M(w,p,y,E){let A=null,C=y.isPointLight===!0?w.customDistanceMaterial:w.customDepthMaterial;if(C!==void 0)A=C;else if(A=y.isPointLight===!0?l:a,n.localClippingEnabled&&p.clipShadows===!0&&Array.isArray(p.clippingPlanes)&&p.clippingPlanes.length!==0||p.displacementMap&&p.displacementScale!==0||p.alphaMap&&p.alphaTest>0||p.map&&p.alphaTest>0||p.alphaToCoverage===!0){let F=A.uuid,H=p.uuid,L=c[F];L===void 0&&(L={},c[F]=L);let O=L[H];O===void 0&&(O=A.clone(),L[H]=O,p.addEventListener("dispose",R)),A=O}if(A.visible=p.visible,A.wireframe=p.wireframe,E===dr?A.side=p.shadowSide!==null?p.shadowSide:p.side:A.side=p.shadowSide!==null?p.shadowSide:d[p.side],A.alphaMap=p.alphaMap,A.alphaTest=p.alphaToCoverage===!0?.5:p.alphaTest,A.map=p.map,A.clipShadows=p.clipShadows,A.clippingPlanes=p.clippingPlanes,A.clipIntersection=p.clipIntersection,A.displacementMap=p.displacementMap,A.displacementScale=p.displacementScale,A.displacementBias=p.displacementBias,A.wireframeLinewidth=p.wireframeLinewidth,A.linewidth=p.linewidth,y.isPointLight===!0&&A.isMeshDistanceMaterial===!0){let F=n.properties.get(A);F.light=y}return A}function v(w,p,y,E,A,C){if(w.visible===!1)return;if(w.layers.test(A)&&(w.isMesh||w.isLine||w.isPoints)&&(w.castShadow||w.receiveShadow&&C===dr)&&(!w.frustumCulled||w.intersectsFrustum(i))){w.modelViewMatrix.multiplyMatrices(y.matrixWorldInverse,w.matrixWorld);let L=t.update(w),O=w.material;if(Array.isArray(O)){let G=L.groups;for(let U=0,X=G.length;U<X;U++){let B=G[U],W=O[B.materialIndex];if(W&&W.visible){let j=M(w,W,E,C);w.onBeforeShadow(n,w,p,y,L,j,B),n.renderBufferDirect(y,null,L,j,w,B),w.onAfterShadow(n,w,p,y,L,j,B)}}}else if(O.visible){let G=M(w,O,E,C);w.onBeforeShadow(n,w,p,y,L,G,null),n.renderBufferDirect(y,null,L,G,w,null),w.onAfterShadow(n,w,p,y,L,G,null)}}let H=w.children;for(let L=0,O=H.length;L<O;L++)v(H[L],p,y,E,A,C)}function R(w){w.target.removeEventListener("dispose",R);for(let y in c){let E=c[y],A=w.target.uuid;A in E&&(E[A].dispose(),delete E[A])}}}function Gy(n,t){function e(){let P=!1,tt=new Ge,nt=null,Mt=new Ge(0,0,0,0);return{setMask:function(St){nt!==St&&!P&&(n.colorMask(St,St,St,St),nt=St)},setLocked:function(St){P=St},setClear:function(St,ft,$t,se,xt){xt===!0&&(St*=se,ft*=se,$t*=se),tt.set(St,ft,$t,se),Mt.equals(tt)===!1&&(n.clearColor(St,ft,$t,se),Mt.copy(tt))},reset:function(){P=!1,nt=null,Mt.set(-1,0,0,0)}}}function i(){let P=!1,tt=!1,nt=null,Mt=null,St=null;return{setReversed:function(ft){if(tt!==ft){let $t=t.get("EXT_clip_control");ft?$t.clipControlEXT($t.LOWER_LEFT_EXT,$t.ZERO_TO_ONE_EXT):$t.clipControlEXT($t.LOWER_LEFT_EXT,$t.NEGATIVE_ONE_TO_ONE_EXT),tt=ft;let se=St;St=null,this.setClear(se)}},getReversed:function(){return tt},setTest:function(ft){ft?Ct(n.DEPTH_TEST):Wt(n.DEPTH_TEST)},setMask:function(ft){nt!==ft&&!P&&(n.depthMask(ft),nt=ft)},setFunc:function(ft){if(tt&&(ft=ud[ft]),Mt!==ft){switch(ft){case La:n.depthFunc(n.NEVER);break;case Da:n.depthFunc(n.ALWAYS);break;case Na:n.depthFunc(n.LESS);break;case sr:n.depthFunc(n.LEQUAL);break;case Ua:n.depthFunc(n.EQUAL);break;case Fa:n.depthFunc(n.GEQUAL);break;case Oa:n.depthFunc(n.GREATER);break;case Ba:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}Mt=ft}},setLocked:function(ft){P=ft},setClear:function(ft){St!==ft&&(St=ft,tt&&(ft=1-ft),n.clearDepth(ft))},reset:function(){P=!1,nt=null,Mt=null,St=null,tt=!1}}}function s(){let P=!1,tt=null,nt=null,Mt=null,St=null,ft=null,$t=null,se=null,xt=null;return{setTest:function(zt){P||(zt?Ct(n.STENCIL_TEST):Wt(n.STENCIL_TEST))},setMask:function(zt){tt!==zt&&!P&&(n.stencilMask(zt),tt=zt)},setFunc:function(zt,ue,Dt){(nt!==zt||Mt!==ue||St!==Dt)&&(n.stencilFunc(zt,ue,Dt),nt=zt,Mt=ue,St=Dt)},setOp:function(zt,ue,Dt){(ft!==zt||$t!==ue||se!==Dt)&&(n.stencilOp(zt,ue,Dt),ft=zt,$t=ue,se=Dt)},setLocked:function(zt){P=zt},setClear:function(zt){xt!==zt&&(n.clearStencil(zt),xt=zt)},reset:function(){P=!1,tt=null,nt=null,Mt=null,St=null,ft=null,$t=null,se=null,xt=null}}}let r=new e,o=new i,a=new s,l={},c=new WeakMap,h={},d={},u={},f=new WeakMap,_=[],b=null,m=!1,g=null,x=null,M=null,v=null,R=null,w=null,p=null,y=new ge(0,0,0),E=0,A=!1,C=null,F=null,H=null,L=null,O=null,G=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),U=!1,X=0,B=n.getParameter(n.VERSION);B.indexOf("WebGL")!==-1?(X=parseFloat(/^WebGL (\d)/.exec(B)[1]),U=X>=1):B.indexOf("OpenGL ES")!==-1&&(X=parseFloat(/^OpenGL ES (\d)/.exec(B)[1]),U=X>=2);let W=null,j={},dt=n.getParameter(n.SCISSOR_BOX),It=n.getParameter(n.VIEWPORT),Z=new Ge().fromArray(dt),vt=new Ge().fromArray(It);function Ut(P,tt,nt,Mt){let St=new Uint8Array(4),ft=n.createTexture();n.bindTexture(P,ft),n.texParameteri(P,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(P,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let $t=0;$t<nt;$t++)P===n.TEXTURE_3D||P===n.TEXTURE_2D_ARRAY?n.texImage3D(tt,0,n.RGBA,1,1,Mt,0,n.RGBA,n.UNSIGNED_BYTE,St):n.texImage2D(tt+$t,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,St);return ft}let Ft={};Ft[n.TEXTURE_2D]=Ut(n.TEXTURE_2D,n.TEXTURE_2D,1),Ft[n.TEXTURE_CUBE_MAP]=Ut(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),Ft[n.TEXTURE_2D_ARRAY]=Ut(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),Ft[n.TEXTURE_3D]=Ut(n.TEXTURE_3D,n.TEXTURE_3D,1,1),r.setClear(0,0,0,1),o.setClear(1),a.setClear(0),Ct(n.DEPTH_TEST),o.setFunc(sr),Ot(!1),At(bh),Ct(n.CULL_FACE),bt(Ts);function Ct(P){h[P]!==!0&&(n.enable(P),h[P]=!0)}function Wt(P){h[P]!==!1&&(n.disable(P),h[P]=!1)}function ve(P,tt){return u[P]!==tt?(n.bindFramebuffer(P,tt),u[P]=tt,P===n.DRAW_FRAMEBUFFER&&(u[n.FRAMEBUFFER]=tt),P===n.FRAMEBUFFER&&(u[n.DRAW_FRAMEBUFFER]=tt),!0):!1}function Jt(P,tt){let nt=_,Mt=!1;if(P){nt=f.get(tt),nt===void 0&&(nt=[],f.set(tt,nt));let St=P.textures;if(nt.length!==St.length||nt[0]!==n.COLOR_ATTACHMENT0){for(let ft=0,$t=St.length;ft<$t;ft++)nt[ft]=n.COLOR_ATTACHMENT0+ft;nt.length=St.length,Mt=!0}}else nt[0]!==n.BACK&&(nt[0]=n.BACK,Mt=!0);Mt&&n.drawBuffers(nt)}function ce(P){return b!==P?(n.useProgram(P),b=P,!0):!1}let fe={[Es]:n.FUNC_ADD,[Df]:n.FUNC_SUBTRACT,[Nf]:n.FUNC_REVERSE_SUBTRACT};fe[Uf]=n.MIN,fe[Ff]=n.MAX;let ct={[Of]:n.ZERO,[Bf]:n.ONE,[kf]:n.SRC_COLOR,[Ah]:n.SRC_ALPHA,[Xf]:n.SRC_ALPHA_SATURATE,[Vf]:n.DST_COLOR,[Hf]:n.DST_ALPHA,[zf]:n.ONE_MINUS_SRC_COLOR,[Rh]:n.ONE_MINUS_SRC_ALPHA,[Wf]:n.ONE_MINUS_DST_COLOR,[Gf]:n.ONE_MINUS_DST_ALPHA,[qf]:n.CONSTANT_COLOR,[Yf]:n.ONE_MINUS_CONSTANT_COLOR,[$f]:n.CONSTANT_ALPHA,[Zf]:n.ONE_MINUS_CONSTANT_ALPHA};function bt(P,tt,nt,Mt,St,ft,$t,se,xt,zt){if(P===Ts){m===!0&&(Wt(n.BLEND),m=!1);return}if(m===!1&&(Ct(n.BLEND),m=!0),P!==Lf){if(P!==g||zt!==A){if((x!==Es||R!==Es)&&(n.blendEquation(n.FUNC_ADD),x=Es,R=Es),zt)switch(P){case pr:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case wh:n.blendFunc(n.ONE,n.ONE);break;case Th:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case Eh:n.blendFuncSeparate(n.DST_COLOR,n.ONE_MINUS_SRC_ALPHA,n.ZERO,n.ONE);break;default:le("WebGLState: Invalid blending: ",P);break}else switch(P){case pr:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case wh:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE,n.ONE,n.ONE);break;case Th:le("WebGLState: SubtractiveBlending requires material.premultipliedAlpha = true");break;case Eh:le("WebGLState: MultiplyBlending requires material.premultipliedAlpha = true");break;default:le("WebGLState: Invalid blending: ",P);break}M=null,v=null,w=null,p=null,y.set(0,0,0),E=0,g=P,A=zt}return}St=St||tt,ft=ft||nt,$t=$t||Mt,(tt!==x||St!==R)&&(n.blendEquationSeparate(fe[tt],fe[St]),x=tt,R=St),(nt!==M||Mt!==v||ft!==w||$t!==p)&&(n.blendFuncSeparate(ct[nt],ct[Mt],ct[ft],ct[$t]),M=nt,v=Mt,w=ft,p=$t),(se.equals(y)===!1||xt!==E)&&(n.blendColor(se.r,se.g,se.b,xt),y.copy(se),E=xt),g=P,A=!1}function _t(P,tt){P.side===vn?Wt(n.CULL_FACE):Ct(n.CULL_FACE);let nt=P.side===ln;tt&&(nt=!nt),Ot(nt),P.blending===pr&&P.transparent===!1?bt(Ts):bt(P.blending,P.blendEquation,P.blendSrc,P.blendDst,P.blendEquationAlpha,P.blendSrcAlpha,P.blendDstAlpha,P.blendColor,P.blendAlpha,P.premultipliedAlpha),o.setFunc(P.depthFunc),o.setTest(P.depthTest),o.setMask(P.depthWrite),r.setMask(P.colorWrite);let Mt=P.stencilWrite;a.setTest(Mt),Mt&&(a.setMask(P.stencilWriteMask),a.setFunc(P.stencilFunc,P.stencilRef,P.stencilFuncMask),a.setOp(P.stencilFail,P.stencilZFail,P.stencilZPass)),Gt(P.polygonOffset,P.polygonOffsetFactor,P.polygonOffsetUnits),P.alphaToCoverage===!0?Ct(n.SAMPLE_ALPHA_TO_COVERAGE):Wt(n.SAMPLE_ALPHA_TO_COVERAGE)}function Ot(P){C!==P&&(P?n.frontFace(n.CW):n.frontFace(n.CCW),C=P)}function At(P){P!==Cf?(Ct(n.CULL_FACE),P!==F&&(P===bh?n.cullFace(n.BACK):P===Pf?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):Wt(n.CULL_FACE),F=P}function he(P){P!==H&&(U&&n.lineWidth(P),H=P)}function Gt(P,tt,nt){P?(Ct(n.POLYGON_OFFSET_FILL),(L!==tt||O!==nt)&&(L=tt,O=nt,o.getReversed()&&(tt=-tt,nt=-nt),n.polygonOffset(tt,nt))):Wt(n.POLYGON_OFFSET_FILL)}function de(P){P?Ct(n.SCISSOR_TEST):Wt(n.SCISSOR_TEST)}function Xt(P){P===void 0&&(P=n.TEXTURE0+G-1),W!==P&&(n.activeTexture(P),W=P)}function Kt(P,tt,nt){nt===void 0&&(W===null?nt=n.TEXTURE0+G-1:nt=W);let Mt=j[nt];Mt===void 0&&(Mt={type:void 0,texture:void 0},j[nt]=Mt),(Mt.type!==P||Mt.texture!==tt)&&(W!==nt&&(n.activeTexture(nt),W=nt),n.bindTexture(P,tt||Ft[P]),Mt.type=P,Mt.texture=tt)}function z(){let P=j[W];P!==void 0&&P.type!==void 0&&(n.bindTexture(P.type,null),P.type=void 0,P.texture=void 0)}function Ne(){try{n.compressedTexImage2D(...arguments)}catch(P){le("WebGLState:",P)}}function ee(){try{n.compressedTexImage3D(...arguments)}catch(P){le("WebGLState:",P)}}function Re(){try{n.texSubImage2D(...arguments)}catch(P){le("WebGLState:",P)}}function Lt(){try{n.texSubImage3D(...arguments)}catch(P){le("WebGLState:",P)}}function Ce(){try{n.compressedTexSubImage2D(...arguments)}catch(P){le("WebGLState:",P)}}function te(){try{n.compressedTexSubImage3D(...arguments)}catch(P){le("WebGLState:",P)}}function qt(){try{n.texStorage2D(...arguments)}catch(P){le("WebGLState:",P)}}function I(){try{n.texStorage3D(...arguments)}catch(P){le("WebGLState:",P)}}function S(){try{n.texImage2D(...arguments)}catch(P){le("WebGLState:",P)}}function $(){try{n.texImage3D(...arguments)}catch(P){le("WebGLState:",P)}}function pt(P){return d[P]!==void 0?d[P]:n.getParameter(P)}function lt(P,tt){d[P]!==tt&&(n.pixelStorei(P,tt),d[P]=tt)}function Tt(P){Z.equals(P)===!1&&(n.scissor(P.x,P.y,P.z,P.w),Z.copy(P))}function Pt(P){vt.equals(P)===!1&&(n.viewport(P.x,P.y,P.z,P.w),vt.copy(P))}function ot(P,tt){let nt=c.get(tt);nt===void 0&&(nt=new WeakMap,c.set(tt,nt));let Mt=nt.get(P);Mt===void 0&&(Mt=n.getUniformBlockIndex(tt,P.name),n.uniformBlockBinding(tt,Mt,Mt),nt.set(P,Mt))}function at(P,tt,nt){let St=c.get(tt).get(P);l[St]!==nt&&(n.bindBufferBase(n.UNIFORM_BUFFER,St,nt),l[St]=nt)}function Et(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),o.setReversed(!1),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),n.pixelStorei(n.PACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_ALIGNMENT,4),n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,!1),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,!1),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,n.BROWSER_DEFAULT_WEBGL),n.pixelStorei(n.PACK_ROW_LENGTH,0),n.pixelStorei(n.PACK_SKIP_PIXELS,0),n.pixelStorei(n.PACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_ROW_LENGTH,0),n.pixelStorei(n.UNPACK_IMAGE_HEIGHT,0),n.pixelStorei(n.UNPACK_SKIP_PIXELS,0),n.pixelStorei(n.UNPACK_SKIP_ROWS,0),n.pixelStorei(n.UNPACK_SKIP_IMAGES,0),h={},d={},W=null,j={},u={},l={},f=new WeakMap,_=[],b=null,m=!1,g=null,x=null,M=null,v=null,R=null,w=null,p=null,y=new ge(0,0,0),E=0,A=!1,C=null,F=null,H=null,L=null,O=null,Z.set(0,0,n.canvas.width,n.canvas.height),vt.set(0,0,n.canvas.width,n.canvas.height),r.reset(),o.reset(),a.reset()}return{buffers:{color:r,depth:o,stencil:a},enable:Ct,disable:Wt,bindFramebuffer:ve,drawBuffers:Jt,useProgram:ce,setBlending:bt,setMaterial:_t,setFlipSided:Ot,setCullFace:At,setLineWidth:he,setPolygonOffset:Gt,setScissorTest:de,activeTexture:Xt,bindTexture:Kt,unbindTexture:z,compressedTexImage2D:Ne,compressedTexImage3D:ee,texImage2D:S,texImage3D:$,pixelStorei:lt,getParameter:pt,updateUBOMapping:ot,uniformBlockBinding:at,texStorage2D:qt,texStorage3D:I,texSubImage2D:Re,texSubImage3D:Lt,compressedTexSubImage2D:Ce,compressedTexSubImage3D:te,scissor:Tt,viewport:Pt,reset:Et}}function Vy(n,t,e,i,s,r,o){let a=t.has("WEBGL_multisampled_render_to_texture")?t.get("WEBGL_multisampled_render_to_texture"):null,l=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),c=new wt,h=new WeakMap,d=new Set,u,f=new WeakMap,_=new Set,b=new FinalizationRegistry(I=>_.delete(I)),m=!1;try{m=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function g(I,S){return m?new OffscreenCanvas(I,S):qr("canvas")}function x(I,S,$){let pt=1,lt=qt(I);if((lt.width>$||lt.height>$)&&(pt=$/Math.max(lt.width,lt.height)),pt<1)if(typeof HTMLImageElement<"u"&&I instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&I instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&I instanceof ImageBitmap||typeof VideoFrame<"u"&&I instanceof VideoFrame){let Tt=Math.floor(pt*lt.width),Pt=Math.floor(pt*lt.height);u===void 0&&(u=g(Tt,Pt));let ot=S?g(Tt,Pt):u;return ot.width=Tt,ot.height=Pt,ot.getContext("2d").drawImage(I,0,0,Tt,Pt),oe("WebGLRenderer: Texture has been resized from ("+lt.width+"x"+lt.height+") to ("+Tt+"x"+Pt+")."),ot}else return"data"in I&&oe("WebGLRenderer: Image in DataTexture is too big ("+lt.width+"x"+lt.height+")."),I;return I}function M(I){return I.generateMipmaps}function v(I){n.generateMipmap(I)}function R(I){return I.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:I.isWebGL3DRenderTarget?n.TEXTURE_3D:I.isWebGLArrayRenderTarget||I.isCompressedArrayTexture?n.TEXTURE_2D_ARRAY:n.TEXTURE_2D}function w(I,S,$,pt,lt,Tt=!1){if(I!==null){if(n[I]!==void 0)return n[I];oe("WebGLRenderer: Attempt to use non-existing WebGL internal format '"+I+"'")}let Pt;pt&&(Pt=t.get("EXT_texture_norm16"),Pt||oe("WebGLRenderer: Unable to use normalized textures without EXT_texture_norm16 extension"));let ot=S;if(S===n.RED&&($===n.FLOAT&&(ot=n.R32F),$===n.HALF_FLOAT&&(ot=n.R16F),$===n.UNSIGNED_BYTE&&(ot=n.R8),$===n.UNSIGNED_SHORT&&Pt&&(ot=Pt.R16_EXT),$===n.SHORT&&Pt&&(ot=Pt.R16_SNORM_EXT)),S===n.RED_INTEGER&&($===n.UNSIGNED_BYTE&&(ot=n.R8UI),$===n.UNSIGNED_SHORT&&(ot=n.R16UI),$===n.UNSIGNED_INT&&(ot=n.R32UI),$===n.BYTE&&(ot=n.R8I),$===n.SHORT&&(ot=n.R16I),$===n.INT&&(ot=n.R32I)),S===n.RG&&($===n.FLOAT&&(ot=n.RG32F),$===n.HALF_FLOAT&&(ot=n.RG16F),$===n.UNSIGNED_BYTE&&(ot=n.RG8),$===n.UNSIGNED_SHORT&&Pt&&(ot=Pt.RG16_EXT),$===n.SHORT&&Pt&&(ot=Pt.RG16_SNORM_EXT)),S===n.RG_INTEGER&&($===n.UNSIGNED_BYTE&&(ot=n.RG8UI),$===n.UNSIGNED_SHORT&&(ot=n.RG16UI),$===n.UNSIGNED_INT&&(ot=n.RG32UI),$===n.BYTE&&(ot=n.RG8I),$===n.SHORT&&(ot=n.RG16I),$===n.INT&&(ot=n.RG32I)),S===n.RGB_INTEGER&&($===n.UNSIGNED_BYTE&&(ot=n.RGB8UI),$===n.UNSIGNED_SHORT&&(ot=n.RGB16UI),$===n.UNSIGNED_INT&&(ot=n.RGB32UI),$===n.BYTE&&(ot=n.RGB8I),$===n.SHORT&&(ot=n.RGB16I),$===n.INT&&(ot=n.RGB32I)),S===n.RGBA_INTEGER&&($===n.UNSIGNED_BYTE&&(ot=n.RGBA8UI),$===n.UNSIGNED_SHORT&&(ot=n.RGBA16UI),$===n.UNSIGNED_INT&&(ot=n.RGBA32UI),$===n.BYTE&&(ot=n.RGBA8I),$===n.SHORT&&(ot=n.RGBA16I),$===n.INT&&(ot=n.RGBA32I)),S===n.RGB&&($===n.UNSIGNED_SHORT&&Pt&&(ot=Pt.RGB16_EXT),$===n.SHORT&&Pt&&(ot=Pt.RGB16_SNORM_EXT),$===n.UNSIGNED_INT_5_9_9_9_REV&&(ot=n.RGB9_E5),$===n.UNSIGNED_INT_10F_11F_11F_REV&&(ot=n.R11F_G11F_B10F)),S===n.RGBA){let at=Tt?Xr:be.getTransfer(lt);$===n.FLOAT&&(ot=n.RGBA32F),$===n.HALF_FLOAT&&(ot=n.RGBA16F),$===n.UNSIGNED_BYTE&&(ot=at===De?n.SRGB8_ALPHA8:n.RGBA8),$===n.UNSIGNED_SHORT&&Pt&&(ot=Pt.RGBA16_EXT),$===n.SHORT&&Pt&&(ot=Pt.RGBA16_SNORM_EXT),$===n.UNSIGNED_SHORT_4_4_4_4&&(ot=n.RGBA4),$===n.UNSIGNED_SHORT_5_5_5_1&&(ot=n.RGB5_A1)}return(ot===n.R16F||ot===n.R32F||ot===n.RG16F||ot===n.RG32F||ot===n.RGBA16F||ot===n.RGBA32F)&&t.get("EXT_color_buffer_float"),ot}function p(I,S){let $;return I?S===null||S===$n||S===Rs?$=n.DEPTH24_STENCIL8:S===Hn?$=n.DEPTH32F_STENCIL8:S===gr&&($=n.DEPTH24_STENCIL8,oe("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):S===null||S===$n||S===Rs?$=n.DEPTH_COMPONENT24:S===Hn?$=n.DEPTH_COMPONENT32F:S===gr&&($=n.DEPTH_COMPONENT16),$}function y(I,S){return M(I)===!0||I.isFramebufferTexture&&I.minFilter!==qe&&I.minFilter!==_n?Math.log2(Math.max(S.width,S.height))+1:I.mipmaps.length>0?I.mipmaps.length:I.isCompressedTexture&&Array.isArray(I.image)?S.mipmaps.length:1}function E(I){let S=new WeakRef(I);i.get(I).__ref=S,_.add(S),b.register(I,S,S)}function A(I){let S=i.get(I).__ref;S!==void 0&&(_.delete(S),b.unregister(S))}function C(I){H(I.target)}function F(I){L(I.target)}function H(I){I.removeEventListener("dispose",C),A(I),G(I),I.isVideoTexture&&h.delete(I),I.isHTMLTexture&&d.delete(I)}function L(I){I.removeEventListener("dispose",F),A(I),X(I)}function O(){for(let I of _){let S=I.deref();S!==void 0&&(S.isRenderTarget===!0?L(S):H(S))}_.clear(),d.clear()}function G(I){let S=i.get(I);if(S.__webglInit===void 0)return;let $=I.source,pt=f.get($);if(pt){let lt=pt[S.__cacheKey];lt.usedTimes--,lt.usedTimes===0&&U(I),Object.keys(pt).length===0&&f.delete($)}i.remove(I)}function U(I){let S=i.get(I);n.deleteTexture(S.__webglTexture);let $=I.source,pt=f.get($);delete pt[S.__cacheKey],o.memory.textures--}function X(I){let S=i.get(I);S.__depthDisposeCallback&&S.__depthDisposeCallback();let $=I.depthTexture;if($&&$.renderTarget===I&&H($),I.isWebGLCubeRenderTarget)for(let lt=0;lt<6;lt++){if(Array.isArray(S.__webglFramebuffer[lt]))for(let Tt=0;Tt<S.__webglFramebuffer[lt].length;Tt++)n.deleteFramebuffer(S.__webglFramebuffer[lt][Tt]);else n.deleteFramebuffer(S.__webglFramebuffer[lt]);S.__webglDepthbuffer&&n.deleteRenderbuffer(S.__webglDepthbuffer[lt])}else{if(Array.isArray(S.__webglFramebuffer))for(let lt=0;lt<S.__webglFramebuffer.length;lt++)n.deleteFramebuffer(S.__webglFramebuffer[lt]);else n.deleteFramebuffer(S.__webglFramebuffer);if(S.__webglDepthbuffer&&n.deleteRenderbuffer(S.__webglDepthbuffer),S.__webglMultisampledFramebuffer&&n.deleteFramebuffer(S.__webglMultisampledFramebuffer),S.__webglColorRenderbuffer)for(let lt=0;lt<S.__webglColorRenderbuffer.length;lt++)S.__webglColorRenderbuffer[lt]&&n.deleteRenderbuffer(S.__webglColorRenderbuffer[lt]);S.__webglDepthRenderbuffer&&n.deleteRenderbuffer(S.__webglDepthRenderbuffer)}let pt=I.textures;for(let lt=0,Tt=pt.length;lt<Tt;lt++){let Pt=i.get(pt[lt]);Pt.__webglTexture&&(n.deleteTexture(Pt.__webglTexture),o.memory.textures--),i.remove(pt[lt])}i.remove(I)}let B=0;function W(){B=0}function j(){return B}function dt(I){B=I}function It(){let I=B;return I>=s.maxTextures&&oe("WebGLTextures: Trying to use "+(I+1)+" texture units while this GPU supports only "+s.maxTextures),B+=1,I}function Z(I){let S=[];return S.push(I.wrapS),S.push(I.wrapT),S.push(I.wrapR||0),S.push(I.magFilter),S.push(I.minFilter),S.push(I.anisotropy),S.push(I.internalFormat),S.push(I.format),S.push(I.type),S.push(I.generateMipmaps),S.push(I.mipmapsAutoUpdate),S.push(I.premultiplyAlpha),S.push(I.flipY),S.push(I.unpackAlignment),S.push(I.colorSpace),S.join()}function vt(I,S){let $=i.get(I);if(I.isVideoTexture&&Ce(I),I.isRenderTargetTexture===!1&&I.isExternalTexture!==!0&&I.version>0&&$.__version!==I.version){let pt=I.image;if(pt===null)oe("WebGLRenderer: Texture marked for update but no image data found.");else if(pt.complete===!1)oe("WebGLRenderer: Texture marked for update but image is incomplete");else{_t($,I,S);return}}else I.isExternalTexture&&($.__webglTexture=I.sourceTexture?I.sourceTexture:null);e.bindTexture(n.TEXTURE_2D,$.__webglTexture,n.TEXTURE0+S)}function Ut(I,S){let $=i.get(I);if(I.isRenderTargetTexture===!1&&I.version>0&&$.__version!==I.version){_t($,I,S);return}else I.isExternalTexture&&($.__webglTexture=I.sourceTexture?I.sourceTexture:null);e.bindTexture(n.TEXTURE_2D_ARRAY,$.__webglTexture,n.TEXTURE0+S)}function Ft(I,S){let $=i.get(I);if(I.isRenderTargetTexture===!1&&I.version>0&&$.__version!==I.version){_t($,I,S);return}e.bindTexture(n.TEXTURE_3D,$.__webglTexture,n.TEXTURE0+S)}function Ct(I,S){let $=i.get(I);if(I.version>0&&$.__version!==I.version){Ot($,I,S);return}e.bindTexture(n.TEXTURE_CUBE_MAP,$.__webglTexture,n.TEXTURE0+S)}let Wt={[rr]:n.REPEAT,[ni]:n.CLAMP_TO_EDGE,[ka]:n.MIRRORED_REPEAT},ve={[qe]:n.NEAREST,[Qf]:n.NEAREST_MIPMAP_NEAREST,[Eo]:n.NEAREST_MIPMAP_LINEAR,[_n]:n.LINEAR,[gl]:n.LINEAR_MIPMAP_NEAREST,[Ci]:n.LINEAR_MIPMAP_LINEAR},Jt={[nd]:n.NEVER,[Wh]:n.ALWAYS,[id]:n.LESS,[Gh]:n.LEQUAL,[sd]:n.EQUAL,[Vh]:n.GEQUAL,[rd]:n.GREATER,[od]:n.NOTEQUAL};function ce(I,S){if(S.type===Hn&&t.has("OES_texture_float_linear")===!1&&(S.magFilter===_n||S.magFilter===gl||S.magFilter===Eo||S.magFilter===Ci||S.minFilter===_n||S.minFilter===gl||S.minFilter===Eo||S.minFilter===Ci)&&oe("WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(I,n.TEXTURE_WRAP_S,Wt[S.wrapS]),n.texParameteri(I,n.TEXTURE_WRAP_T,Wt[S.wrapT]),(I===n.TEXTURE_3D||I===n.TEXTURE_2D_ARRAY)&&n.texParameteri(I,n.TEXTURE_WRAP_R,Wt[S.wrapR]),n.texParameteri(I,n.TEXTURE_MAG_FILTER,ve[S.magFilter]),n.texParameteri(I,n.TEXTURE_MIN_FILTER,ve[S.minFilter]),S.compareFunction&&(n.texParameteri(I,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(I,n.TEXTURE_COMPARE_FUNC,Jt[S.compareFunction])),t.has("EXT_texture_filter_anisotropic")===!0){if(S.magFilter===qe||S.minFilter!==Eo&&S.minFilter!==Ci||S.type===Hn&&t.has("OES_texture_float_linear")===!1)return;if(S.anisotropy>1||i.get(S).__currentAnisotropy){let $=t.get("EXT_texture_filter_anisotropic");n.texParameterf(I,$.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(S.anisotropy,s.getMaxAnisotropy())),i.get(S).__currentAnisotropy=S.anisotropy}}}function fe(I,S){let $=!1;I.__webglInit===void 0&&(I.__webglInit=!0,S.addEventListener("dispose",C),E(S));let pt=S.source,lt=f.get(pt);lt===void 0&&(lt={},f.set(pt,lt));let Tt=Z(S);if(Tt!==I.__cacheKey){lt[Tt]===void 0&&(lt[Tt]={texture:n.createTexture(),usedTimes:0},o.memory.textures++,$=!0),lt[Tt].usedTimes++;let Pt=lt[I.__cacheKey];Pt!==void 0&&(lt[I.__cacheKey].usedTimes--,Pt.usedTimes===0&&U(S)),I.__cacheKey=Tt,I.__webglTexture=lt[Tt].texture}return $}function ct(I,S,$){return Math.floor(Math.floor(I/$)/S)}function bt(I,S,$,pt){let Tt=I.updateRanges;if(Tt.length===0)e.texSubImage2D(n.TEXTURE_2D,0,0,0,S.width,S.height,$,pt,S.data);else{Tt.sort((P,tt)=>P.start-tt.start);let Pt=0;for(let P=1;P<Tt.length;P++){let tt=Tt[Pt],nt=Tt[P],Mt=tt.start+tt.count,St=ct(nt.start,S.width,4),ft=ct(tt.start,S.width,4);nt.start<=Mt+1&&St===ft&&ct(nt.start+nt.count-1,S.width,4)===St?tt.count=Math.max(tt.count,nt.start+nt.count-tt.start):(++Pt,Tt[Pt]=nt)}Tt.length=Pt+1;let ot=e.getParameter(n.UNPACK_ROW_LENGTH),at=e.getParameter(n.UNPACK_SKIP_PIXELS),Et=e.getParameter(n.UNPACK_SKIP_ROWS);e.pixelStorei(n.UNPACK_ROW_LENGTH,S.width);for(let P=0,tt=Tt.length;P<tt;P++){let nt=Tt[P],Mt=Math.floor(nt.start/4),St=Math.ceil(nt.count/4),ft=Mt%S.width,$t=Math.floor(Mt/S.width),se=St,xt=1;e.pixelStorei(n.UNPACK_SKIP_PIXELS,ft),e.pixelStorei(n.UNPACK_SKIP_ROWS,$t),e.texSubImage2D(n.TEXTURE_2D,0,ft,$t,se,xt,$,pt,S.data)}I.clearUpdateRanges(),e.pixelStorei(n.UNPACK_ROW_LENGTH,ot),e.pixelStorei(n.UNPACK_SKIP_PIXELS,at),e.pixelStorei(n.UNPACK_SKIP_ROWS,Et)}}function _t(I,S,$){let pt=n.TEXTURE_2D;(S.isDataArrayTexture||S.isCompressedArrayTexture)&&(pt=n.TEXTURE_2D_ARRAY),S.isData3DTexture&&(pt=n.TEXTURE_3D);let lt=fe(I,S),Tt=S.source;e.bindTexture(pt,I.__webglTexture,n.TEXTURE0+$);let Pt=i.get(Tt);if(Tt.version!==Pt.__version||lt===!0){if(e.activeTexture(n.TEXTURE0+$),(typeof ImageBitmap<"u"&&S.image instanceof ImageBitmap)===!1){let xt=be.getPrimaries(be.workingColorSpace),zt=S.colorSpace===Ii?null:be.getPrimaries(S.colorSpace),ue=S.colorSpace===Ii||xt===zt?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,S.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,S.premultiplyAlpha),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,ue)}e.pixelStorei(n.UNPACK_ALIGNMENT,S.unpackAlignment);let at=x(S.image,!1,s.maxTextureSize);at=te(S,at);let Et=r.convert(S.format,S.colorSpace),P=r.convert(S.type),tt=w(S.internalFormat,Et,P,S.normalized,S.colorSpace,S.isVideoTexture);ce(pt,S);let nt,Mt=S.mipmaps,St=S.isVideoTexture!==!0,ft=Pt.__version===void 0||lt===!0,$t=Tt.dataReady,se=y(S,at);if(S.isDepthTexture)tt=p(S.format===Pi,S.type),ft&&(St?e.texStorage2D(n.TEXTURE_2D,1,tt,at.width,at.height):e.texImage2D(n.TEXTURE_2D,0,tt,at.width,at.height,0,Et,P,null));else if(S.isDataTexture)if(Mt.length>0){St&&ft&&e.texStorage2D(n.TEXTURE_2D,se,tt,Mt[0].width,Mt[0].height);for(let xt=0,zt=Mt.length;xt<zt;xt++)nt=Mt[xt],St?$t&&e.texSubImage2D(n.TEXTURE_2D,xt,0,0,nt.width,nt.height,Et,P,nt.data):e.texImage2D(n.TEXTURE_2D,xt,tt,nt.width,nt.height,0,Et,P,nt.data);S.generateMipmaps=!1}else St?(ft&&e.texStorage2D(n.TEXTURE_2D,se,tt,at.width,at.height),$t&&bt(S,at,Et,P)):e.texImage2D(n.TEXTURE_2D,0,tt,at.width,at.height,0,Et,P,at.data);else if(S.isCompressedTexture)if(S.isCompressedArrayTexture){St&&ft&&e.texStorage3D(n.TEXTURE_2D_ARRAY,se,tt,Mt[0].width,Mt[0].height,at.depth);for(let xt=0,zt=Mt.length;xt<zt;xt++)if(nt=Mt[xt],S.format!==Jn)if(Et!==null)if(St){if($t)if(S.layerUpdates.size>0){let ue=Qh(nt.width,nt.height,S.format,S.type);for(let Dt of S.layerUpdates){let Se=nt.data.subarray(Dt*ue/nt.data.BYTES_PER_ELEMENT,(Dt+1)*ue/nt.data.BYTES_PER_ELEMENT);e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,xt,0,0,Dt,nt.width,nt.height,1,Et,Se)}}else e.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,xt,0,0,0,nt.width,nt.height,at.depth,Et,nt.data)}else e.compressedTexImage3D(n.TEXTURE_2D_ARRAY,xt,tt,nt.width,nt.height,at.depth,0,nt.data,0,0);else oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else St?$t&&e.texSubImage3D(n.TEXTURE_2D_ARRAY,xt,0,0,0,nt.width,nt.height,at.depth,Et,P,nt.data):e.texImage3D(n.TEXTURE_2D_ARRAY,xt,tt,nt.width,nt.height,at.depth,0,Et,P,nt.data);S.layerUpdates.size>0&&S.clearLayerUpdates()}else{St&&ft&&e.texStorage2D(n.TEXTURE_2D,se,tt,Mt[0].width,Mt[0].height);for(let xt=0,zt=Mt.length;xt<zt;xt++)nt=Mt[xt],S.format!==Jn?Et!==null?St?$t&&e.compressedTexSubImage2D(n.TEXTURE_2D,xt,0,0,nt.width,nt.height,Et,nt.data):e.compressedTexImage2D(n.TEXTURE_2D,xt,tt,nt.width,nt.height,0,nt.data):oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):St?$t&&e.texSubImage2D(n.TEXTURE_2D,xt,0,0,nt.width,nt.height,Et,P,nt.data):e.texImage2D(n.TEXTURE_2D,xt,tt,nt.width,nt.height,0,Et,P,nt.data)}else if(S.isDataArrayTexture)if(St){if(ft&&e.texStorage3D(n.TEXTURE_2D_ARRAY,se,tt,at.width,at.height,at.depth),$t)if(S.layerUpdates.size>0){let xt=Qh(at.width,at.height,S.format,S.type);for(let zt of S.layerUpdates){let ue=at.data.subarray(zt*xt/at.data.BYTES_PER_ELEMENT,(zt+1)*xt/at.data.BYTES_PER_ELEMENT);e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,zt,at.width,at.height,1,Et,P,ue)}S.clearLayerUpdates()}else e.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,at.width,at.height,at.depth,Et,P,at.data)}else e.texImage3D(n.TEXTURE_2D_ARRAY,0,tt,at.width,at.height,at.depth,0,Et,P,at.data);else if(S.isData3DTexture)St?(ft&&e.texStorage3D(n.TEXTURE_3D,se,tt,at.width,at.height,at.depth),$t&&e.texSubImage3D(n.TEXTURE_3D,0,0,0,0,at.width,at.height,at.depth,Et,P,at.data)):e.texImage3D(n.TEXTURE_3D,0,tt,at.width,at.height,at.depth,0,Et,P,at.data);else if(S.isFramebufferTexture){if(ft)if(St)e.texStorage2D(n.TEXTURE_2D,se,tt,at.width,at.height);else{let xt=at.width,zt=at.height;for(let ue=0;ue<se;ue++)e.texImage2D(n.TEXTURE_2D,ue,tt,xt,zt,0,Et,P,null),xt>>=1,zt>>=1}}else if(S.isHTMLTexture){if("texElementImage2D"in n){let xt=n.canvas;if(xt.hasAttribute("layoutsubtree")||xt.setAttribute("layoutsubtree","true"),at.parentNode!==xt){xt.appendChild(at),d.add(S),xt.onpaint=zt=>{let ue=zt.changedElements;for(let Dt of d)ue.includes(Dt.image)&&(Dt.needsUpdate=!0)},xt.requestPaint();return}if(n.texElementImage2D.length===3)n.texElementImage2D(n.TEXTURE_2D,n.RGBA8,at);else{let ue=n.RGBA,Dt=n.RGBA,Se=n.UNSIGNED_BYTE;n.texElementImage2D(n.TEXTURE_2D,0,ue,Dt,Se,at)}n.texParameteri(n.TEXTURE_2D,n.TEXTURE_MIN_FILTER,n.LINEAR),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_S,n.CLAMP_TO_EDGE),n.texParameteri(n.TEXTURE_2D,n.TEXTURE_WRAP_T,n.CLAMP_TO_EDGE)}}else if(Mt.length>0){if(St&&ft){let xt=qt(Mt[0]);e.texStorage2D(n.TEXTURE_2D,se,tt,xt.width,xt.height)}for(let xt=0,zt=Mt.length;xt<zt;xt++)nt=Mt[xt],St?$t&&e.texSubImage2D(n.TEXTURE_2D,xt,0,0,Et,P,nt):e.texImage2D(n.TEXTURE_2D,xt,tt,Et,P,nt);S.generateMipmaps=!1}else if(St){if(ft){let xt=qt(at);e.texStorage2D(n.TEXTURE_2D,se,tt,xt.width,xt.height)}$t&&e.texSubImage2D(n.TEXTURE_2D,0,0,0,Et,P,at)}else e.texImage2D(n.TEXTURE_2D,0,tt,Et,P,at);M(S)&&S.mipmapsAutoUpdate===!0&&v(pt),Pt.__version=Tt.version,S.onUpdate&&S.onUpdate(S)}I.__version=S.version}function Ot(I,S,$){if(S.image.length!==6)return;let pt=fe(I,S),lt=S.source;e.bindTexture(n.TEXTURE_CUBE_MAP,I.__webglTexture,n.TEXTURE0+$);let Tt=i.get(lt);if(lt.version!==Tt.__version||pt===!0){e.activeTexture(n.TEXTURE0+$);let Pt=be.getPrimaries(be.workingColorSpace),ot=S.colorSpace===Ii?null:be.getPrimaries(S.colorSpace),at=S.colorSpace===Ii||Pt===ot?n.NONE:n.BROWSER_DEFAULT_WEBGL;e.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,S.flipY),e.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,S.premultiplyAlpha),e.pixelStorei(n.UNPACK_ALIGNMENT,S.unpackAlignment),e.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,at);let Et=S.isCompressedTexture||S.image[0].isCompressedTexture,P=S.image[0]&&S.image[0].isDataTexture,tt=[];for(let Dt=0;Dt<6;Dt++)!Et&&!P?tt[Dt]=x(S.image[Dt],!0,s.maxCubemapSize):tt[Dt]=P?S.image[Dt].image:S.image[Dt],tt[Dt]=te(S,tt[Dt]);let nt=tt[0],Mt=r.convert(S.format,S.colorSpace),St=r.convert(S.type),ft=w(S.internalFormat,Mt,St,S.normalized,S.colorSpace),$t=S.isVideoTexture!==!0,se=Tt.__version===void 0||pt===!0,xt=lt.dataReady,zt=y(S,nt);ce(n.TEXTURE_CUBE_MAP,S);let ue;if(S.isDepthTexture){if(ft=p(S.format===Pi,S.type),se)if($t)e.texStorage2D(n.TEXTURE_CUBE_MAP,1,ft,nt.width,nt.height);else for(let Dt=0;Dt<6;Dt++)e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,0,ft,nt.width,nt.height,0,Mt,St,null)}else if(Et){$t&&se&&e.texStorage2D(n.TEXTURE_CUBE_MAP,zt,ft,nt.width,nt.height);for(let Dt=0;Dt<6;Dt++){ue=tt[Dt].mipmaps;for(let Se=0;Se<ue.length;Se++){let Pe=ue[Se];S.format!==Jn?Mt!==null?$t?xt&&e.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se,0,0,Pe.width,Pe.height,Mt,Pe.data):e.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se,ft,Pe.width,Pe.height,0,Pe.data):oe("WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):$t?xt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se,0,0,Pe.width,Pe.height,Mt,St,Pe.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se,ft,Pe.width,Pe.height,0,Mt,St,Pe.data)}}}else{if(ue=S.mipmaps,$t&&se){ue.length>0&&zt++;let Dt=qt(tt[0]);e.texStorage2D(n.TEXTURE_CUBE_MAP,zt,ft,Dt.width,Dt.height)}for(let Dt=0;Dt<6;Dt++)if(P){$t?xt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,0,0,0,tt[Dt].width,tt[Dt].height,Mt,St,tt[Dt].data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,0,ft,tt[Dt].width,tt[Dt].height,0,Mt,St,tt[Dt].data);for(let Se=0;Se<ue.length;Se++){let bn=ue[Se].image[Dt].image;$t?xt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se+1,0,0,bn.width,bn.height,Mt,St,bn.data):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se+1,ft,bn.width,bn.height,0,Mt,St,bn.data)}}else{$t?xt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,0,0,0,Mt,St,tt[Dt]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,0,ft,Mt,St,tt[Dt]);for(let Se=0;Se<ue.length;Se++){let Pe=ue[Se];$t?xt&&e.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se+1,0,0,Mt,St,Pe.image[Dt]):e.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+Dt,Se+1,ft,Mt,St,Pe.image[Dt])}}}M(S)&&S.mipmapsAutoUpdate===!0&&v(n.TEXTURE_CUBE_MAP),Tt.__version=lt.version,S.onUpdate&&S.onUpdate(S)}I.__version=S.version}function At(I,S,$,pt,lt,Tt){let Pt=r.convert($.format,$.colorSpace),ot=r.convert($.type),at=w($.internalFormat,Pt,ot,$.normalized,$.colorSpace),Et=i.get(S),P=i.get($);if(P.__renderTarget=S,!Et.__hasExternalTextures){let tt=Math.max(1,S.width>>Tt),nt=Math.max(1,S.height>>Tt);lt===n.TEXTURE_3D||lt===n.TEXTURE_2D_ARRAY?e.texImage3D(lt,Tt,at,tt,nt,S.depth,0,Pt,ot,null):e.texImage2D(lt,Tt,at,tt,nt,0,Pt,ot,null)}e.bindFramebuffer(n.FRAMEBUFFER,I),Lt(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,pt,lt,P.__webglTexture,0,Re(S)):(lt===n.TEXTURE_2D||lt>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&lt<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,pt,lt,P.__webglTexture,Tt),e.bindFramebuffer(n.FRAMEBUFFER,null)}function he(I,S,$){if(n.bindRenderbuffer(n.RENDERBUFFER,I),S.depthBuffer){let pt=S.depthTexture,lt=pt&&pt.isDepthTexture?pt.type:null,Tt=p(S.stencilBuffer,lt),Pt=S.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;Lt(S)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,Re(S),Tt,S.width,S.height):$?n.renderbufferStorageMultisample(n.RENDERBUFFER,Re(S),Tt,S.width,S.height):n.renderbufferStorage(n.RENDERBUFFER,Tt,S.width,S.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,Pt,n.RENDERBUFFER,I)}else{let pt=S.textures;for(let lt=0;lt<pt.length;lt++){let Tt=pt[lt],Pt=r.convert(Tt.format,Tt.colorSpace),ot=r.convert(Tt.type),at=w(Tt.internalFormat,Pt,ot,Tt.normalized,Tt.colorSpace);Lt(S)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,Re(S),at,S.width,S.height):$?n.renderbufferStorageMultisample(n.RENDERBUFFER,Re(S),at,S.width,S.height):n.renderbufferStorage(n.RENDERBUFFER,at,S.width,S.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function Gt(I,S,$){let pt=S.isWebGLCubeRenderTarget===!0;if(e.bindFramebuffer(n.FRAMEBUFFER,I),!(S.depthTexture&&S.depthTexture.isDepthTexture))throw new Error("THREE.WebGLTextures: renderTarget.depthTexture must be an instance of THREE.DepthTexture.");let lt=i.get(S.depthTexture);lt.__renderTarget=S;let Tt=pt?S.depthTexture.image[0]:S.depthTexture.image;(!lt.__webglTexture||Tt.width!==S.width||Tt.height!==S.height)&&(Tt.width=S.width,Tt.height=S.height,S.depthTexture.needsUpdate=!0),pt?Ct(S.depthTexture,0):vt(S.depthTexture,0);let Pt=lt.__webglTexture,ot=Re(S),at=pt?n.TEXTURE_CUBE_MAP_POSITIVE_X+$:n.TEXTURE_2D,Et=S.depthTexture.format===Pi?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;if(S.depthTexture.format===bi)Lt(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,Et,at,Pt,0,ot):n.framebufferTexture2D(n.FRAMEBUFFER,Et,at,Pt,0);else if(S.depthTexture.format===Pi)Lt(S)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,Et,at,Pt,0,ot):n.framebufferTexture2D(n.FRAMEBUFFER,Et,at,Pt,0);else throw new Error("THREE.WebGLTextures: Unknown depthTexture format.")}function de(I){let S=i.get(I),$=I.isWebGLCubeRenderTarget===!0;if(S.__boundDepthTexture!==I.depthTexture){let pt=I.depthTexture;if(S.__depthDisposeCallback&&S.__depthDisposeCallback(),pt){let lt=()=>{delete S.__boundDepthTexture,delete S.__depthDisposeCallback,pt.removeEventListener("dispose",lt)};pt.addEventListener("dispose",lt),S.__depthDisposeCallback=lt}S.__boundDepthTexture=pt}if(I.depthTexture&&!S.__autoAllocateDepthBuffer)if($)for(let pt=0;pt<6;pt++)Gt(S.__webglFramebuffer[pt],I,pt);else I.texture.mipmaps.length>0?Gt(S.__webglFramebuffer[0],I,0):Gt(S.__webglFramebuffer,I,0);else if($){S.__webglDepthbuffer=[];for(let pt=0;pt<6;pt++)if(e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer[pt]),S.__webglDepthbuffer[pt]===void 0)S.__webglDepthbuffer[pt]=n.createRenderbuffer(),he(S.__webglDepthbuffer[pt],I,!1);else{let lt=I.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Tt=S.__webglDepthbuffer[pt];n.bindRenderbuffer(n.RENDERBUFFER,Tt),n.framebufferRenderbuffer(n.FRAMEBUFFER,lt,n.RENDERBUFFER,Tt)}}else if(I.texture.mipmaps.length>0?e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer[0]):e.bindFramebuffer(n.FRAMEBUFFER,S.__webglFramebuffer),S.__webglDepthbuffer===void 0)S.__webglDepthbuffer=n.createRenderbuffer(),he(S.__webglDepthbuffer,I,!1);else{let lt=I.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Tt=S.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,Tt),n.framebufferRenderbuffer(n.FRAMEBUFFER,lt,n.RENDERBUFFER,Tt)}e.bindFramebuffer(n.FRAMEBUFFER,null)}function Xt(I,S,$){let pt=i.get(I);S!==void 0&&At(pt.__webglFramebuffer,I,I.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),$!==void 0&&de(I)}function Kt(I){let S=I.texture,$=i.get(I),pt=i.get(S);I.addEventListener("dispose",F),E(I);let lt=I.textures,Tt=I.isWebGLCubeRenderTarget===!0,Pt=lt.length>1;if(Pt||(pt.__webglTexture===void 0&&(pt.__webglTexture=n.createTexture()),pt.__version=S.version,o.memory.textures++),Tt){$.__webglFramebuffer=[];for(let ot=0;ot<6;ot++)if(S.mipmaps.length>0){$.__webglFramebuffer[ot]=[];for(let at=0;at<S.mipmaps.length;at++)$.__webglFramebuffer[ot][at]=n.createFramebuffer()}else $.__webglFramebuffer[ot]=n.createFramebuffer()}else{if(S.mipmaps.length>0){$.__webglFramebuffer=[];for(let ot=0;ot<S.mipmaps.length;ot++)$.__webglFramebuffer[ot]=n.createFramebuffer()}else $.__webglFramebuffer=n.createFramebuffer();if(Pt)for(let ot=0,at=lt.length;ot<at;ot++){let Et=i.get(lt[ot]);Et.__webglTexture===void 0&&(Et.__webglTexture=n.createTexture(),o.memory.textures++)}if(I.samples>0&&Lt(I)===!1){$.__webglMultisampledFramebuffer=n.createFramebuffer(),$.__webglColorRenderbuffer=[],e.bindFramebuffer(n.FRAMEBUFFER,$.__webglMultisampledFramebuffer);for(let ot=0;ot<lt.length;ot++){let at=lt[ot];$.__webglColorRenderbuffer[ot]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,$.__webglColorRenderbuffer[ot]);let Et=r.convert(at.format,at.colorSpace),P=r.convert(at.type),tt=w(at.internalFormat,Et,P,at.normalized,at.colorSpace,I.isXRRenderTarget===!0),nt=Re(I);n.renderbufferStorageMultisample(n.RENDERBUFFER,nt,tt,I.width,I.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+ot,n.RENDERBUFFER,$.__webglColorRenderbuffer[ot])}n.bindRenderbuffer(n.RENDERBUFFER,null),I.depthBuffer&&($.__webglDepthRenderbuffer=n.createRenderbuffer(),he($.__webglDepthRenderbuffer,I,!0)),e.bindFramebuffer(n.FRAMEBUFFER,null)}}if(Tt){e.bindTexture(n.TEXTURE_CUBE_MAP,pt.__webglTexture),ce(n.TEXTURE_CUBE_MAP,S);for(let ot=0;ot<6;ot++)if(S.mipmaps.length>0)for(let at=0;at<S.mipmaps.length;at++)At($.__webglFramebuffer[ot][at],I,S,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+ot,at);else At($.__webglFramebuffer[ot],I,S,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+ot,0);M(S)?v(n.TEXTURE_CUBE_MAP):S.mipmaps.length>0&&n.texParameteri(n.TEXTURE_CUBE_MAP,n.TEXTURE_MAX_LEVEL,S.mipmaps.length-1),e.unbindTexture()}else if(Pt){for(let ot=0,at=lt.length;ot<at;ot++){let Et=lt[ot],P=i.get(Et),tt=n.TEXTURE_2D;(I.isWebGL3DRenderTarget||I.isWebGLArrayRenderTarget)&&(tt=I.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(tt,P.__webglTexture),ce(tt,Et),At($.__webglFramebuffer,I,Et,n.COLOR_ATTACHMENT0+ot,tt,0),M(Et)&&v(tt)}e.unbindTexture()}else{let ot=n.TEXTURE_2D;if((I.isWebGL3DRenderTarget||I.isWebGLArrayRenderTarget)&&(ot=I.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),e.bindTexture(ot,pt.__webglTexture),ce(ot,S),S.mipmaps.length>0)for(let at=0;at<S.mipmaps.length;at++)At($.__webglFramebuffer[at],I,S,n.COLOR_ATTACHMENT0,ot,at);else At($.__webglFramebuffer,I,S,n.COLOR_ATTACHMENT0,ot,0);M(S)?v(ot):S.mipmaps.length>0&&n.texParameteri(ot,n.TEXTURE_MAX_LEVEL,S.mipmaps.length-1),e.unbindTexture()}I.depthBuffer&&de(I)}function z(I){let S=I.textures;for(let $=0,pt=S.length;$<pt;$++){let lt=S[$];if(M(lt)&&lt.mipmapsAutoUpdate===!0){let Tt=R(I),Pt=i.get(lt).__webglTexture;e.bindTexture(Tt,Pt),v(Tt),e.unbindTexture()}}}let Ne=[];function ee(I){if(I.samples>0){if(Lt(I)===!1){let S=I.textures,$=I.width,pt=I.height,lt=n.COLOR_BUFFER_BIT,Tt=I.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Pt=i.get(I),ot=S.length>1;if(ot)for(let Et=0;Et<S.length;Et++)e.bindFramebuffer(n.FRAMEBUFFER,Pt.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+Et,n.RENDERBUFFER,null),e.bindFramebuffer(n.FRAMEBUFFER,Pt.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+Et,n.TEXTURE_2D,null,0);e.bindFramebuffer(n.READ_FRAMEBUFFER,Pt.__webglMultisampledFramebuffer),I.texture.mipmaps.length>0?e.bindFramebuffer(n.DRAW_FRAMEBUFFER,Pt.__webglFramebuffer[0]):e.bindFramebuffer(n.DRAW_FRAMEBUFFER,Pt.__webglFramebuffer);for(let Et=0;Et<S.length;Et++){if(I.resolveDepthBuffer&&(I.depthBuffer&&(lt|=n.DEPTH_BUFFER_BIT),I.stencilBuffer&&I.resolveStencilBuffer&&(lt|=n.STENCIL_BUFFER_BIT)),ot){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,Pt.__webglColorRenderbuffer[Et]);let P=i.get(S[Et]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,P,0)}n.blitFramebuffer(0,0,$,pt,0,0,$,pt,lt,n.NEAREST),l===!0&&(Ne.length=0,Ne.push(n.COLOR_ATTACHMENT0+Et),I.depthBuffer&&I.storeMultisampledDepthBuffer===!1&&Ne.push(Tt),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Ne))}if(e.bindFramebuffer(n.READ_FRAMEBUFFER,null),e.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),ot)for(let Et=0;Et<S.length;Et++){e.bindFramebuffer(n.FRAMEBUFFER,Pt.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+Et,n.RENDERBUFFER,Pt.__webglColorRenderbuffer[Et]);let P=i.get(S[Et]).__webglTexture;e.bindFramebuffer(n.FRAMEBUFFER,Pt.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+Et,n.TEXTURE_2D,P,0)}e.bindFramebuffer(n.DRAW_FRAMEBUFFER,Pt.__webglMultisampledFramebuffer)}else if(I.depthBuffer&&I.storeMultisampledDepthBuffer===!1&&l){let S=I.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[S])}}}function Re(I){return Math.min(s.maxSamples,I.samples)}function Lt(I){let S=i.get(I);return I.samples>0&&t.has("WEBGL_multisampled_render_to_texture")===!0&&S.__useRenderToTexture!==!1}function Ce(I){let S=o.render.frame;h.get(I)!==S&&(h.set(I,S),I.update())}function te(I,S){let $=I.colorSpace,pt=I.format,lt=I.type;return I.isCompressedTexture===!0||I.isVideoTexture===!0||$!==Wr&&$!==Ii&&(be.getTransfer($)===De?(pt!==Jn||lt!==Mn)&&oe("WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):le("WebGLTextures: Unsupported texture color space:",$)),S}function qt(I){return typeof HTMLImageElement<"u"&&I instanceof HTMLImageElement?(c.width=I.naturalWidth||I.width,c.height=I.naturalHeight||I.height):typeof VideoFrame<"u"&&I instanceof VideoFrame?(c.width=I.displayWidth,c.height=I.displayHeight):(c.width=I.width,c.height=I.height),c}this.allocateTextureUnit=It,this.resetTextureUnits=W,this.getTextureUnits=j,this.setTextureUnits=dt,this.setTexture2D=vt,this.setTexture2DArray=Ut,this.setTexture3D=Ft,this.setTextureCube=Ct,this.rebindTextures=Xt,this.setupRenderTarget=Kt,this.updateRenderTargetMipmap=z,this.updateMultisampleRenderTarget=ee,this.setupDepthRenderbuffer=de,this.setupFrameBufferTexture=At,this.useMultisampledRTT=Lt,this.dispose=O}function Wy(n,t){function e(i,s=Ii){let r,o=be.getTransfer(s);if(i===Mn)return n.UNSIGNED_BYTE;if(i===xl)return n.UNSIGNED_SHORT_4_4_4_4;if(i===yl)return n.UNSIGNED_SHORT_5_5_5_1;if(i===Bh)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===kh)return n.UNSIGNED_INT_10F_11F_11F_REV;if(i===Fh)return n.BYTE;if(i===Oh)return n.SHORT;if(i===gr)return n.UNSIGNED_SHORT;if(i===_l)return n.INT;if(i===$n)return n.UNSIGNED_INT;if(i===Hn)return n.FLOAT;if(i===Zn)return n.HALF_FLOAT;if(i===zh)return n.ALPHA;if(i===Hh)return n.RGB;if(i===Jn)return n.RGBA;if(i===bi)return n.DEPTH_COMPONENT;if(i===Pi)return n.DEPTH_STENCIL;if(i===vl)return n.RED;if(i===Ml)return n.RED_INTEGER;if(i===ns)return n.RG;if(i===Sl)return n.RG_INTEGER;if(i===bl)return n.RGBA_INTEGER;if(i===Ao||i===Ro||i===Co||i===Po)if(o===De)if(r=t.get("WEBGL_compressed_texture_s3tc_srgb"),r!==null){if(i===Ao)return r.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Ro)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===Co)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Po)return r.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(r=t.get("WEBGL_compressed_texture_s3tc"),r!==null){if(i===Ao)return r.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Ro)return r.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===Co)return r.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Po)return r.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===wl||i===Tl||i===El||i===Al)if(r=t.get("WEBGL_compressed_texture_pvrtc"),r!==null){if(i===wl)return r.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===Tl)return r.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===El)return r.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===Al)return r.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===Rl||i===Cl||i===Pl||i===Il||i===Ll||i===Io||i===Dl)if(r=t.get("WEBGL_compressed_texture_etc"),r!==null){if(i===Rl||i===Cl)return o===De?r.COMPRESSED_SRGB8_ETC2:r.COMPRESSED_RGB8_ETC2;if(i===Pl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:r.COMPRESSED_RGBA8_ETC2_EAC;if(i===Il)return r.COMPRESSED_R11_EAC;if(i===Ll)return r.COMPRESSED_SIGNED_R11_EAC;if(i===Io)return r.COMPRESSED_RG11_EAC;if(i===Dl)return r.COMPRESSED_SIGNED_RG11_EAC}else return null;if(i===Nl||i===Ul||i===Fl||i===Ol||i===Bl||i===kl||i===zl||i===Hl||i===Gl||i===Vl||i===Wl||i===Xl||i===ql||i===Yl)if(r=t.get("WEBGL_compressed_texture_astc"),r!==null){if(i===Nl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:r.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===Ul)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:r.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===Fl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:r.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===Ol)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:r.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===Bl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:r.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===kl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:r.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===zl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:r.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===Hl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:r.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===Gl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:r.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===Vl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:r.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===Wl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:r.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===Xl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:r.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===ql)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:r.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===Yl)return o===De?r.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:r.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===$l||i===Zl||i===Jl)if(r=t.get("EXT_texture_compression_bptc"),r!==null){if(i===$l)return o===De?r.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:r.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===Zl)return r.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===Jl)return r.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===Kl||i===Ql||i===Lo||i===jl)if(r=t.get("EXT_texture_compression_rgtc"),r!==null){if(i===Kl)return r.COMPRESSED_RED_RGTC1_EXT;if(i===Ql)return r.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===Lo)return r.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===jl)return r.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===Rs?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:e}}var Xy=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,qy=`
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

}`,fu=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(t,e){if(this.texture===null){let i=new no(t.texture);(t.depthNear!==e.depthNear||t.depthFar!==e.depthFar)&&(this.depthNear=t.depthNear,this.depthFar=t.depthFar),this.texture=i}}getMesh(t){if(this.texture!==null&&this.mesh===null){let e=t.cameras[0].viewport,i=new zn({vertexShader:Xy,fragmentShader:qy,uniforms:{depthColor:{value:this.texture},depthWidth:{value:e.z},depthHeight:{value:e.w}}});this.mesh=new Te(new Ai(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},du=class extends si{constructor(t,e){super();let i=this,s=null,r=1,o=null,a="local-floor",l=1,c=null,h=null,d=null,u=null,f=null,_=null,b=typeof XRWebGLBinding<"u",m=new fu,g={},x=e.getContextAttributes(),M=null,v=null,R=[],w=[],p=new wt,y=null,E=null,A=new dn;A.viewport=new Ge;let C=new dn;C.viewport=new Ge;let F=[A,C],H=new ul,L=null,O=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(Z){let vt=R[Z];return vt===void 0&&(vt=new cr,R[Z]=vt),vt.getTargetRaySpace()},this.getControllerGrip=function(Z){let vt=R[Z];return vt===void 0&&(vt=new cr,R[Z]=vt),vt.getGripSpace()},this.getHand=function(Z){let vt=R[Z];return vt===void 0&&(vt=new cr,R[Z]=vt),vt.getHandSpace()};function G(Z){let vt=w.indexOf(Z.inputSource);if(vt===-1)return;let Ut=R[vt];Ut!==void 0&&(Ut.update(Z.inputSource,Z.frame,c||o),Ut.dispatchEvent({type:Z.type,data:Z.inputSource}))}function U(){s.removeEventListener("select",G),s.removeEventListener("selectstart",G),s.removeEventListener("selectend",G),s.removeEventListener("squeeze",G),s.removeEventListener("squeezestart",G),s.removeEventListener("squeezeend",G),s.removeEventListener("end",U),s.removeEventListener("inputsourceschange",X);for(let Z=0;Z<R.length;Z++){let vt=w[Z];vt!==null&&(w[Z]=null,R[Z].disconnect(vt))}L=null,O=null,m.reset();for(let Z in g)delete g[Z];if(t.setRenderTarget(M),f=null,u=null,d=null,s=null,v=null,It.stop(),i.isPresenting=!1,t.setPixelRatio(y),t.setSize(p.width,p.height,!1),E!==null){let Z=E.camera;Z.fov=E.fov,Z.zoom=E.zoom,Z.updateProjectionMatrix(),E=null}i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(Z){r=Z,i.isPresenting===!0&&oe("WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(Z){a=Z,i.isPresenting===!0&&oe("WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return c||o},this.setReferenceSpace=function(Z){c=Z},this.getBaseLayer=function(){return u!==null?u:f},this.getBinding=function(){return d===null&&b&&(d=new XRWebGLBinding(s,e)),d},this.getFrame=function(){return _},this.getSession=function(){return s},this.setSession=async function(Z){if(s=Z,s!==null){if(M=t.getRenderTarget(),s.addEventListener("select",G),s.addEventListener("selectstart",G),s.addEventListener("selectend",G),s.addEventListener("squeeze",G),s.addEventListener("squeezestart",G),s.addEventListener("squeezeend",G),s.addEventListener("end",U),s.addEventListener("inputsourceschange",X),x.xrCompatible!==!0&&await e.makeXRCompatible(),y=t.getPixelRatio(),t.getSize(p),b&&"createProjectionLayer"in XRWebGLBinding.prototype){let Ut=null,Ft=null,Ct=null;x.depth&&(Ct=x.stencil?e.DEPTH24_STENCIL8:e.DEPTH_COMPONENT24,Ut=x.stencil?Pi:bi,Ft=x.stencil?Rs:$n);let Wt={colorFormat:e.RGBA8,depthFormat:Ct,scaleFactor:r};d=this.getBinding(),u=d.createProjectionLayer(Wt),s.updateRenderState({layers:[u]}),t.setPixelRatio(1),t.setSize(u.textureWidth,u.textureHeight,!1),v=new An(u.textureWidth,u.textureHeight,{format:Jn,type:Mn,depthTexture:new Ei(u.textureWidth,u.textureHeight,Ft,void 0,void 0,void 0,void 0,void 0,void 0,Ut),stencilBuffer:x.stencil,colorSpace:t.outputColorSpace,samples:x.antialias?4:0,resolveDepthBuffer:u.ignoreDepthValues===!1,resolveStencilBuffer:u.ignoreDepthValues===!1,storeMultisampledDepthBuffer:u.ignoreDepthValues===!1,storeMultisampledStencilBuffer:u.ignoreDepthValues===!1})}else{let Ut={antialias:x.antialias,alpha:!0,depth:x.depth,stencil:x.stencil,framebufferScaleFactor:r};f=new XRWebGLLayer(s,e,Ut),s.updateRenderState({baseLayer:f}),t.setPixelRatio(1),t.setSize(f.framebufferWidth,f.framebufferHeight,!1),v=new An(f.framebufferWidth,f.framebufferHeight,{format:Jn,type:Mn,colorSpace:t.outputColorSpace,stencilBuffer:x.stencil,resolveDepthBuffer:f.ignoreDepthValues===!1,resolveStencilBuffer:f.ignoreDepthValues===!1,storeMultisampledDepthBuffer:f.ignoreDepthValues===!1,storeMultisampledStencilBuffer:f.ignoreDepthValues===!1})}v.isXRRenderTarget=!0,this.setFoveation(l),c=null,o=await s.requestReferenceSpace(a),It.setContext(s),It.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(s!==null)return s.environmentBlendMode},this.getDepthTexture=function(){return m.getDepthTexture()};function X(Z){for(let vt=0;vt<Z.removed.length;vt++){let Ut=Z.removed[vt],Ft=w.indexOf(Ut);Ft>=0&&(w[Ft]=null,R[Ft].disconnect(Ut))}for(let vt=0;vt<Z.added.length;vt++){let Ut=Z.added[vt],Ft=w.indexOf(Ut);if(Ft===-1){for(let Wt=0;Wt<R.length;Wt++)if(Wt>=w.length){w.push(Ut),Ft=Wt;break}else if(w[Wt]===null){w[Wt]=Ut,Ft=Wt;break}if(Ft===-1)break}let Ct=R[Ft];Ct&&Ct.connect(Ut)}}function B(Z,vt){vt===null?Z.matrixWorld.copy(Z.matrix):Z.matrixWorld.multiplyMatrices(vt.matrixWorld,Z.matrix),Z.matrixWorldInverse.copy(Z.matrixWorld).invert()}this.updateCamera=function(Z){if(s===null)return;let vt=Z.near,Ut=Z.far;m.texture!==null&&(m.depthNear>0&&(vt=m.depthNear),m.depthFar>0&&(Ut=m.depthFar)),H.near=C.near=A.near=vt,H.far=C.far=A.far=Ut,(L!==H.near||O!==H.far)&&(s.updateRenderState({depthNear:H.near,depthFar:H.far}),L=H.near,O=H.far),H.layers.mask=Z.layers.mask|6,A.layers.mask=H.layers.mask&-5,C.layers.mask=H.layers.mask&-3;let Ft=Z.parent,Ct=H.cameras;B(H,Ft);for(let Wt=0;Wt<Ct.length;Wt++)B(Ct[Wt],Ft);H.projectionMatrix.copy(A.projectionMatrix),H.projectionMatrixInverse.copy(A.projectionMatrixInverse),E===null&&Z.isPerspectiveCamera&&(E={camera:Z,fov:Z.fov,zoom:Z.zoom}),W(Z,H,Ft)};function W(Z,vt,Ut){Ut===null?Z.matrix.copy(vt.matrixWorld):(Z.matrix.copy(Ut.matrixWorld),Z.matrix.invert(),Z.matrix.multiply(vt.matrixWorld)),Z.matrix.decompose(Z.position,Z.quaternion,Z.scale),Z.updateMatrixWorld(!0),Z.projectionMatrix.copy(vt.projectionMatrix),Z.projectionMatrixInverse.copy(vt.projectionMatrixInverse),Z.isPerspectiveCamera&&(Z.fov=Ha*2*Math.atan(1/Z.projectionMatrix.elements[5]),Z.zoom=1)}this.getCamera=function(){return H},this.getFoveation=function(){if(!(u===null&&f===null))return l},this.setFoveation=function(Z){l=Z,u!==null&&(u.fixedFoveation=Z),f!==null&&f.fixedFoveation!==void 0&&(f.fixedFoveation=Z)},this.hasDepthSensing=function(){return m.texture!==null},this.getDepthSensingMesh=function(){return m.getMesh(H)},this.getCameraTexture=function(Z){return g[Z]};let j=null;function dt(Z,vt){if(h=vt.getViewerPose(c||o),_=vt,h!==null){let Ut=h.views;f!==null&&(t.setRenderTargetFramebuffer(v,f.framebuffer),t.setRenderTarget(v));let Ft=!1;Ut.length!==H.cameras.length&&(H.cameras.length=0,Ft=!0);for(let Jt=0;Jt<Ut.length;Jt++){let ce=Ut[Jt],fe=null;if(f!==null)fe=f.getViewport(ce);else{let bt=d.getViewSubImage(u,ce);fe=bt.viewport,Jt===0&&(t.setRenderTargetTextures(v,bt.colorTexture,bt.depthStencilTexture),t.setRenderTarget(v))}let ct=F[Jt];ct===void 0&&(ct=new dn,ct.layers.enable(Jt),ct.viewport=new Ge,F[Jt]=ct),ct.matrix.fromArray(ce.transform.matrix),ct.matrix.decompose(ct.position,ct.quaternion,ct.scale),ct.projectionMatrix.fromArray(ce.projectionMatrix),ct.projectionMatrixInverse.copy(ct.projectionMatrix).invert(),ct.viewport.set(fe.x,fe.y,fe.width,fe.height),Jt===0&&(H.matrix.copy(ct.matrix),H.matrix.decompose(H.position,H.quaternion,H.scale)),Ft===!0&&H.cameras.push(ct)}let Ct=s.enabledFeatures;if(Ct&&Ct.includes("depth-sensing")&&s.depthUsage=="gpu-optimized"&&b){d=i.getBinding();let Jt=d.getDepthInformation(Ut[0]);Jt&&Jt.isValid&&Jt.texture&&m.init(Jt,s.renderState)}if(Ct&&Ct.includes("camera-access")&&b){t.state.unbindTexture(),d=i.getBinding();for(let Jt=0;Jt<Ut.length;Jt++){let ce=Ut[Jt].camera;if(ce){let fe=g[ce];fe||(fe=new no,g[ce]=fe);let ct=d.getCameraImage(ce);fe.sourceTexture=ct}}}}for(let Ut=0;Ut<R.length;Ut++){let Ft=w[Ut],Ct=R[Ut];Ft!==null&&Ct!==void 0&&Ct.update(Ft,vt,c||o)}j&&j(Z,vt),vt.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:vt}),_=null}let It=new Gd;It.setAnimationLoop(dt),this.setAnimationLoop=function(Z){j=Z},this.dispose=function(){}}},Yy=new Ue,Qd=new pe;Qd.set(-1,0,0,0,1,0,0,0,1);function $y(n,t){function e(m,g){m.matrixAutoUpdate===!0&&m.updateMatrix(),g.value.copy(m.matrix)}function i(m,g){g.color.getRGB(m.fogColor.value,Zh(n)),g.isFog?(m.fogNear.value=g.near,m.fogFar.value=g.far):g.isFogExp2&&(m.fogDensity.value=g.density)}function s(m,g,x,M,v){g.isNodeMaterial?g.uniformsNeedUpdate=!1:g.isMeshBasicMaterial?r(m,g):g.isMeshLambertMaterial?(r(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshToonMaterial?(r(m,g),d(m,g)):g.isMeshPhongMaterial?(r(m,g),h(m,g),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)):g.isMeshStandardMaterial?(r(m,g),u(m,g),g.isMeshPhysicalMaterial&&f(m,g,v)):g.isMeshMatcapMaterial?(r(m,g),_(m,g)):g.isMeshDepthMaterial?r(m,g):g.isMeshDistanceMaterial?(r(m,g),b(m,g)):g.isMeshNormalMaterial?r(m,g):g.isLineBasicMaterial?(o(m,g),g.isLineDashedMaterial&&a(m,g)):g.isPointsMaterial?l(m,g,x,M):g.isSpriteMaterial?c(m,g):g.isShadowMaterial?(m.color.value.copy(g.color),m.opacity.value=g.opacity):g.isShaderMaterial&&(g.uniformsNeedUpdate=!1)}function r(m,g){m.opacity.value=g.opacity,g.color&&m.diffuse.value.copy(g.color),g.emissive&&m.emissive.value.copy(g.emissive).multiplyScalar(g.emissiveIntensity),g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.bumpMap&&(m.bumpMap.value=g.bumpMap,e(g.bumpMap,m.bumpMapTransform),m.bumpScale.value=g.bumpScale,g.side===ln&&(m.bumpScale.value*=-1)),g.normalMap&&(m.normalMap.value=g.normalMap,e(g.normalMap,m.normalMapTransform),m.normalScale.value.copy(g.normalScale),g.side===ln&&m.normalScale.value.negate()),g.displacementMap&&(m.displacementMap.value=g.displacementMap,e(g.displacementMap,m.displacementMapTransform),m.displacementScale.value=g.displacementScale,m.displacementBias.value=g.displacementBias),g.emissiveMap&&(m.emissiveMap.value=g.emissiveMap,e(g.emissiveMap,m.emissiveMapTransform)),g.specularMap&&(m.specularMap.value=g.specularMap,e(g.specularMap,m.specularMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest);let x=t.get(g),M=x.envMap,v=x.envMapRotation;M&&(m.envMap.value=M,m.envMapRotation.value.setFromMatrix4(Yy.makeRotationFromEuler(v)).transpose(),M.isCubeTexture&&M.isRenderTargetTexture===!1&&m.envMapRotation.value.premultiply(Qd),m.reflectivity.value=g.reflectivity,m.ior.value=g.ior,m.refractionRatio.value=g.refractionRatio),g.lightMap&&(m.lightMap.value=g.lightMap,m.lightMapIntensity.value=g.lightMapIntensity,e(g.lightMap,m.lightMapTransform)),g.aoMap&&(m.aoMap.value=g.aoMap,m.aoMapIntensity.value=g.aoMapIntensity,e(g.aoMap,m.aoMapTransform))}function o(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform))}function a(m,g){m.dashSize.value=g.dashSize,m.totalSize.value=g.dashSize+g.gapSize,m.scale.value=g.scale}function l(m,g,x,M){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.size.value=g.size*x,m.scale.value=M*.5,g.map&&(m.map.value=g.map,e(g.map,m.uvTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function c(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.rotation.value=g.rotation,g.map&&(m.map.value=g.map,e(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,e(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function h(m,g){m.specular.value.copy(g.specular),m.shininess.value=Math.max(g.shininess,1e-4)}function d(m,g){g.gradientMap&&(m.gradientMap.value=g.gradientMap)}function u(m,g){m.metalness.value=g.metalness,g.metalnessMap&&(m.metalnessMap.value=g.metalnessMap,e(g.metalnessMap,m.metalnessMapTransform)),m.roughness.value=g.roughness,g.roughnessMap&&(m.roughnessMap.value=g.roughnessMap,e(g.roughnessMap,m.roughnessMapTransform)),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)}function f(m,g,x){m.ior.value=g.ior,g.diffuseRoughness>0&&(m.diffuseRoughness.value=g.diffuseRoughness,g.diffuseRoughnessMap&&(m.diffuseRoughnessMap.value=g.diffuseRoughnessMap,e(g.diffuseRoughnessMap,m.diffuseRoughnessMapTransform))),g.sheen>0&&(m.sheenColor.value.copy(g.sheenColor).multiplyScalar(g.sheen),m.sheenRoughness.value=g.sheenRoughness,g.sheenColorMap&&(m.sheenColorMap.value=g.sheenColorMap,e(g.sheenColorMap,m.sheenColorMapTransform)),g.sheenRoughnessMap&&(m.sheenRoughnessMap.value=g.sheenRoughnessMap,e(g.sheenRoughnessMap,m.sheenRoughnessMapTransform))),g.clearcoat>0&&(m.clearcoat.value=g.clearcoat,m.clearcoatRoughness.value=g.clearcoatRoughness,g.clearcoatMap&&(m.clearcoatMap.value=g.clearcoatMap,e(g.clearcoatMap,m.clearcoatMapTransform)),g.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=g.clearcoatRoughnessMap,e(g.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),g.clearcoatNormalMap&&(m.clearcoatNormalMap.value=g.clearcoatNormalMap,e(g.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(g.clearcoatNormalScale),g.side===ln&&m.clearcoatNormalScale.value.negate())),g.dispersion>0&&(m.dispersion.value=g.dispersion),g.retroreflectivity>0&&(m.retroreflectivity.value=g.retroreflectivity),g.iridescence>0&&(m.iridescence.value=g.iridescence,m.iridescenceIOR.value=g.iridescenceIOR,m.iridescenceThicknessMinimum.value=g.iridescenceThicknessMinimum,m.iridescenceThicknessMaximum.value=g.iridescenceThicknessMaximum,g.iridescenceMap&&(m.iridescenceMap.value=g.iridescenceMap,e(g.iridescenceMap,m.iridescenceMapTransform)),g.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=g.iridescenceThicknessMap,e(g.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),g.transmission>0&&(m.transmission.value=g.transmission,m.transmissionSamplerMap.value=x.texture,m.transmissionSamplerSize.value.set(x.width,x.height),g.transmissionMap&&(m.transmissionMap.value=g.transmissionMap,e(g.transmissionMap,m.transmissionMapTransform)),m.thickness.value=g.thickness,g.thicknessMap&&(m.thicknessMap.value=g.thicknessMap,e(g.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=g.attenuationDistance,m.attenuationColor.value.copy(g.attenuationColor)),g.anisotropy>0&&(m.anisotropyVector.value.set(g.anisotropy*Math.cos(g.anisotropyRotation),g.anisotropy*Math.sin(g.anisotropyRotation)),g.anisotropyMap&&(m.anisotropyMap.value=g.anisotropyMap,e(g.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=g.specularIntensity,m.specularColor.value.copy(g.specularColor),g.specularColorMap&&(m.specularColorMap.value=g.specularColorMap,e(g.specularColorMap,m.specularColorMapTransform)),g.specularIntensityMap&&(m.specularIntensityMap.value=g.specularIntensityMap,e(g.specularIntensityMap,m.specularIntensityMapTransform))}function _(m,g){g.matcap&&(m.matcap.value=g.matcap)}function b(m,g){let x=t.get(g).light;m.referencePosition.value.setFromMatrixPosition(x.matrixWorld),m.nearDistance.value=x.shadow.camera.near,m.farDistance.value=x.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:s}}function Zy(n,t,e,i){let s={},r={};function o(x,M){let v=M.program;i.uniformBlockBinding(x,v,s[x.id])}function a(x,M){let v=s[x.id];v===void 0&&(_(x),v=l(x),s[x.id]=v,x.addEventListener("dispose",m));let R=M.program;i.updateUBOMapping(x,R);let w=t.render.frame;r[x.id]!==w&&(c(x),r[x.id]=w)}function l(x){let M=n.createBuffer(),v=x.__size,R=x.usage;return n.bindBuffer(n.UNIFORM_BUFFER,M),n.bufferData(n.UNIFORM_BUFFER,v,R),n.bindBuffer(n.UNIFORM_BUFFER,null),M}function c(x){let M=s[x.id],v=x.uniforms,R=x.__cache;n.bindBuffer(n.UNIFORM_BUFFER,M);for(let w=0,p=v.length;w<p;w++){let y=v[w];if(Array.isArray(y))for(let E=0,A=y.length;E<A;E++)h(y[E],w,E,R);else h(y,w,0,R)}n.bindBuffer(n.UNIFORM_BUFFER,null)}function h(x,M,v,R){if(u(x,M,v,R)===!0){let w=x.__offset,p=x.value;if(Array.isArray(p)){let y=0;for(let E=0;E<p.length;E++){let A=p[E],C=b(A,!0);d(A,x.__data,y),y+=C.storage/Float32Array.BYTES_PER_ELEMENT}}else d(p,x.__data,0);n.bufferSubData(n.UNIFORM_BUFFER,w,x.__data)}}function d(x,M,v){typeof x=="number"||typeof x=="boolean"?M[v]=x:x.isMatrix3?(M[v]=x.elements[0],M[v+1]=x.elements[1],M[v+2]=x.elements[2],M[v+3]=0,M[v+4]=x.elements[3],M[v+5]=x.elements[4],M[v+6]=x.elements[5],M[v+7]=0,M[v+8]=x.elements[6],M[v+9]=x.elements[7],M[v+10]=x.elements[8],M[v+11]=0):ArrayBuffer.isView(x)?M.set(x.subarray(0,M.length-v),v):x.toArray(M,v)}function u(x,M,v,R){let w=x.value,p=M+"_"+v;if(Array.isArray(w)){R[p]===void 0&&(R[p]=[]);let y=R[p],E=!1;for(let A=0;A<w.length;A++)f(w[A],y,A)===!0&&(E=!0);return E}return f(w,R,p)}function f(x,M,v){if(M[v]===void 0)return typeof x=="number"||typeof x=="boolean"?M[v]=x:ArrayBuffer.isView(x)?M[v]=x.slice():M[v]=x.clone(),!0;{let R=M[v];if(typeof x=="number"||typeof x=="boolean"){if(R!==x)return M[v]=x,!0}else{if(ArrayBuffer.isView(x))return!0;if(R.equals(x)===!1)return R.copy(x),!0}}return!1}function _(x){let M=x.uniforms,v=0,R=16;for(let p=0,y=M.length;p<y;p++){let E=Array.isArray(M[p])?M[p]:[M[p]];for(let A=0,C=E.length;A<C;A++){let F=E[A],H=Array.isArray(F.value)?F.value:[F.value],L=Array.isArray(M[p])||Array.isArray(F.value),O=v;for(let U=0,X=H.length;U<X;U++){let B=H[U],W=b(B,L),j=v%R,dt=j%W.boundary,It=j+dt;v+=dt,It!==0&&R-It<W.storage&&(v+=R-It),U===0&&(O=v),v+=W.storage}let G=F.type==="int"?Int32Array:F.type==="uint"?Uint32Array:Float32Array;F.__data=new G((v-O)/Float32Array.BYTES_PER_ELEMENT),F.__offset=O}}let w=v%R;return w>0&&(v+=R-w),x.__size=v,x.__cache={},this}function b(x,M){let v={boundary:0,storage:0};return typeof x=="number"||typeof x=="boolean"?(v.boundary=4,v.storage=4):x.isVector2?(v.boundary=8,v.storage=8):x.isVector3||x.isColor?(v.boundary=16,v.storage=12):x.isVector4?(v.boundary=16,v.storage=16):x.isMatrix3?(v.boundary=16,v.storage=48):x.isMatrix4?(v.boundary=16,v.storage=64):x.isTexture?oe("WebGLRenderer: Texture samplers can not be part of an uniforms group."):ArrayBuffer.isView(x)?(v.boundary=16,v.storage=x.byteLength):oe("WebGLRenderer: Unsupported uniform value type.",x),M===!0&&(v.boundary=16,v.storage=Math.ceil(v.storage/16)*16),v}function m(x){let M=x.target;M.removeEventListener("dispose",m),n.deleteBuffer(s[M.id]),delete s[M.id],delete r[M.id]}function g(){for(let x in s)n.deleteBuffer(s[x]);s={},r={}}return{bind:o,update:a,dispose:g}}var Jy=new Uint16Array([12469,15057,12620,14925,13266,14620,13807,14376,14323,13990,14545,13625,14713,13328,14840,12882,14931,12528,14996,12233,15039,11829,15066,11525,15080,11295,15085,10976,15082,10705,15073,10495,13880,14564,13898,14542,13977,14430,14158,14124,14393,13732,14556,13410,14702,12996,14814,12596,14891,12291,14937,11834,14957,11489,14958,11194,14943,10803,14921,10506,14893,10278,14858,9960,14484,14039,14487,14025,14499,13941,14524,13740,14574,13468,14654,13106,14743,12678,14818,12344,14867,11893,14889,11509,14893,11180,14881,10751,14852,10428,14812,10128,14765,9754,14712,9466,14764,13480,14764,13475,14766,13440,14766,13347,14769,13070,14786,12713,14816,12387,14844,11957,14860,11549,14868,11215,14855,10751,14825,10403,14782,10044,14729,9651,14666,9352,14599,9029,14967,12835,14966,12831,14963,12804,14954,12723,14936,12564,14917,12347,14900,11958,14886,11569,14878,11247,14859,10765,14828,10401,14784,10011,14727,9600,14660,9289,14586,8893,14508,8533,15111,12234,15110,12234,15104,12216,15092,12156,15067,12010,15028,11776,14981,11500,14942,11205,14902,10752,14861,10393,14812,9991,14752,9570,14682,9252,14603,8808,14519,8445,14431,8145,15209,11449,15208,11451,15202,11451,15190,11438,15163,11384,15117,11274,15055,10979,14994,10648,14932,10343,14871,9936,14803,9532,14729,9218,14645,8742,14556,8381,14461,8020,14365,7603,15273,10603,15272,10607,15267,10619,15256,10631,15231,10614,15182,10535,15118,10389,15042,10167,14963,9787,14883,9447,14800,9115,14710,8665,14615,8318,14514,7911,14411,7507,14279,7198,15314,9675,15313,9683,15309,9712,15298,9759,15277,9797,15229,9773,15166,9668,15084,9487,14995,9274,14898,8910,14800,8539,14697,8234,14590,7790,14479,7409,14367,7067,14178,6621,15337,8619,15337,8631,15333,8677,15325,8769,15305,8871,15264,8940,15202,8909,15119,8775,15022,8565,14916,8328,14804,8009,14688,7614,14569,7287,14448,6888,14321,6483,14088,6171,15350,7402,15350,7419,15347,7480,15340,7613,15322,7804,15287,7973,15229,8057,15148,8012,15046,7846,14933,7611,14810,7357,14682,7069,14552,6656,14421,6316,14251,5948,14007,5528,15356,5942,15356,5977,15353,6119,15348,6294,15332,6551,15302,6824,15249,7044,15171,7122,15070,7050,14949,6861,14818,6611,14679,6349,14538,6067,14398,5651,14189,5311,13935,4958,15359,4123,15359,4153,15356,4296,15353,4646,15338,5160,15311,5508,15263,5829,15188,6042,15088,6094,14966,6001,14826,5796,14678,5543,14527,5287,14377,4985,14133,4586,13869,4257,15360,1563,15360,1642,15358,2076,15354,2636,15341,3350,15317,4019,15273,4429,15203,4732,15105,4911,14981,4932,14836,4818,14679,4621,14517,4386,14359,4156,14083,3795,13808,3437,15360,122,15360,137,15358,285,15355,636,15344,1274,15322,2177,15281,2765,15215,3223,15120,3451,14995,3569,14846,3567,14681,3466,14511,3305,14344,3121,14037,2800,13753,2467,15360,0,15360,1,15359,21,15355,89,15346,253,15325,479,15287,796,15225,1148,15133,1492,15008,1749,14856,1882,14685,1886,14506,1783,14324,1608,13996,1398,13702,1183]),li=null;function Ky(){return li===null&&(li=new Kr(Jy,16,16,ns,Zn),li.name="DFG_LUT",li.minFilter=_n,li.magFilter=_n,li.wrapS=ni,li.wrapT=ni,li.generateMipmaps=!1,li.needsUpdate=!0),li}var nc=class{constructor(t={}){let{canvas:e=ld(),context:i=null,depth:s=!0,stencil:r=!1,alpha:o=!1,antialias:a=!1,premultipliedAlpha:l=!0,preserveDrawingBuffer:c=!1,powerPreference:h="default",failIfMajorPerformanceCaveat:d=!1,reversedDepthBuffer:u=!1,outputBufferType:f=Mn}=t;this.isWebGLRenderer=!0;let _;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");_=i.getContextAttributes().alpha}else _=o;let b=f,m=new Set([bl,Sl,Ml]),g=new Set([Mn,$n,gr,Rs,xl,yl]),x=new Uint32Array(4),M=new Int32Array(4),v={textures:[],min:[],max:[],resolution:[]},R=null,w=null,p=[],y=[],E=null;this.domElement=e,this.debug={checkShaderErrors:!0,diagnostics:{keywords:!1},onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this.toneMapping=ai,this.toneMappingExposure=1,this.transmissionResolutionScale=1;let A=this,C=!1,F=null,H=null,L=null,O=null;this._outputColorSpace=gn;let G=0,U=0,X=null,B=-1,W=null,j=new Ge,dt=new Ge,It=null,Z=new ge(0),vt=0,Ut=e.width,Ft=e.height,Ct=1,Wt=null,ve=null,Jt=new Ge(0,0,Ut,Ft),ce=new Ge(0,0,Ut,Ft),fe=!1,ct=new Zi,bt=new Xa,_t=!1,Ot=!1,At=new Ue,he=new Y,Gt=new Ge,de={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},Xt=!1;function Kt(){return X===null?Ct:1}let z=i;function Ne(T,V){return e.getContext(T,V)}let ee,Re,Lt,Ce,te,qt,I,S,$,pt,lt,Tt,Pt,ot,at,Et,P,tt,nt,Mt,St,ft,$t;try{let T={alpha:!0,depth:s,stencil:r,antialias:a,premultipliedAlpha:l,preserveDrawingBuffer:c,powerPreference:h,failIfMajorPerformanceCaveat:d};if("setAttribute"in e&&e.setAttribute("data-engine",`three.js r${"187"}`),e.addEventListener("webglcontextlost",zt,!1),e.addEventListener("webglcontextrestored",ue,!1),e.addEventListener("webglcontextcreationerror",Dt,!1),z===null){let V="webgl2";if(z=Ne(V,T),z===null)throw Ne(V)?new Error("THREE.WebGLRenderer: Error creating WebGL context with your selected attributes."):new Error("THREE.WebGLRenderer: Error creating WebGL context.")}se()}catch(T){throw e.removeEventListener("webglcontextlost",zt,!1),e.removeEventListener("webglcontextrestored",ue,!1),e.removeEventListener("webglcontextcreationerror",Dt,!1),le("WebGLRenderer: "+T.message),T}function se(){ee=new lx(z),ee.init(),St=new Wy(z,ee),Re=new K_(z,ee,t,St),Lt=new Gy(z,ee),Re.reversedDepthBuffer&&u&&Lt.buffers.depth.setReversed(!0),H=z.createFramebuffer(),L=z.createFramebuffer(),O=z.createFramebuffer(),Ce=new ux(z),te=new Ry,qt=new Vy(z,ee,Lt,te,Re,St,Ce),I=new ax(A),S=new dg(z),ft=new Z_(z,S),$=new cx(z,S,Ce,ft),pt=new dx(z,$,S,ft,Ce),tt=new fx(z,Re,qt),at=new Q_(te),lt=new Ay(A,I,ee,Re,ft,at),Tt=new $y(A,te),Pt=new Py,ot=new Fy(ee),P=new $_(A,I,Lt,pt,_,l),Et=new Hy(A,pt,Re),$t=new Zy(z,Ce,Re,Lt),nt=new J_(z,ee,Ce),Mt=new hx(z,ee,Ce),Ce.programs=lt.programs,A.capabilities=Re,A.extensions=ee,A.properties=te,A.renderLists=Pt,A.shadowMap=Et,A.state=Lt,A.info=Ce}b!==Mn&&(E=new mx(b,e.width,e.height,a,s,r));let xt=new du(A,z);this.xr=xt,this.getContext=function(){return z},this.getContextAttributes=function(){return z.getContextAttributes()},this.forceContextLoss=function(){let T=ee.get("WEBGL_lose_context");T&&T.loseContext()},this.forceContextRestore=function(){let T=ee.get("WEBGL_lose_context");T&&T.restoreContext()},this.getPixelRatio=function(){return Ct},this.setPixelRatio=function(T){T!==void 0&&(Ct=T,this.setSize(Ut,Ft,!1))},this.getSize=function(T){return T.set(Ut,Ft)},this.setSize=function(T,V,it=!0){if(xt.isPresenting){oe("WebGLRenderer: Can't change size while VR device is presenting.");return}Ut=T,Ft=V,e.width=Math.floor(T*Ct),e.height=Math.floor(V*Ct),it===!0&&(e.style.width=T+"px",e.style.height=V+"px"),E!==null&&E.setSize(e.width,e.height),this.setViewport(0,0,T,V)},this.getDrawingBufferSize=function(T){return T.set(Ut*Ct,Ft*Ct).floor()},this.setDrawingBufferSize=function(T,V,it){Ut=T,Ft=V,Ct=it,e.width=Math.floor(T*it),e.height=Math.floor(V*it),this.setViewport(0,0,T,V)},this.setEffects=function(T){if(b===Mn){le("WebGLRenderer: setEffects() requires outputBufferType set to HalfFloatType or FloatType.");return}if(T){for(let V=0;V<T.length;V++)if(T[V].isOutputPass===!0){oe("WebGLRenderer: OutputPass is not needed in setEffects(). Tone mapping and color space conversion are applied automatically.");break}}E.setEffects(T||[])},this.getCurrentViewport=function(T){return T.copy(j)},this.getViewport=function(T){return T.copy(Jt)},this.setViewport=function(T,V,it,K){T.isVector4?Jt.set(T.x,T.y,T.z,T.w):Jt.set(T,V,it,K),Lt.viewport(j.copy(Jt).multiplyScalar(Kt()).round())},this.getScissor=function(T){return T.copy(ce)},this.setScissor=function(T,V,it,K){T.isVector4?ce.set(T.x,T.y,T.z,T.w):ce.set(T,V,it,K),Lt.scissor(dt.copy(ce).multiplyScalar(Kt()).round())},this.getScissorTest=function(){return fe},this.setScissorTest=function(T){Lt.setScissorTest(fe=T)},this.setOpaqueSort=function(T){Wt=T},this.setTransparentSort=function(T){ve=T},this.getClearColor=function(T){return T.copy(P.getClearColor())},this.setClearColor=function(){P.setClearColor(...arguments)},this.getClearAlpha=function(){return P.getClearAlpha()},this.setClearAlpha=function(){P.setClearAlpha(...arguments)},this.clear=function(T=!0,V=!0,it=!0){let K=0;if(T){let Q=!1;if(X!==null){let yt=X.texture.format;Q=m.has(yt)}if(Q){let yt=X.texture.type,Vt=g.has(yt),Rt=P.getClearColor(),Bt=P.getClearAlpha(),Zt=Rt.r,ie=Rt.g,N=Rt.b;Vt?(x[0]=Zt,x[1]=ie,x[2]=N,x[3]=Bt,z.clearBufferuiv(z.COLOR,0,x)):(M[0]=Zt,M[1]=ie,M[2]=N,M[3]=Bt,z.clearBufferiv(z.COLOR,0,M))}else K|=z.COLOR_BUFFER_BIT}V&&(K|=z.DEPTH_BUFFER_BIT,this.state.buffers.depth.setMask(!0)),it&&(K|=z.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),K!==0&&z.clear(K)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.setNodesHandler=function(T){T.setRenderer(this),F=T},this.dispose=function(){e.removeEventListener("webglcontextlost",zt,!1),e.removeEventListener("webglcontextrestored",ue,!1),e.removeEventListener("webglcontextcreationerror",Dt,!1),P.dispose(),Pt.dispose(),ot.dispose(),qt.dispose(),te.dispose(),I.dispose(),pt.dispose(),$.dispose(),ft.dispose(),$t.dispose(),lt.dispose(),xt.dispose(),xt.removeEventListener("sessionstart",rt),xt.removeEventListener("sessionend",gt),Qt.stop()};function zt(T){T.preventDefault(),qh("WebGLRenderer: Context Lost."),C=!0}function ue(){qh("WebGLRenderer: Context Restored."),C=!1;let T=Ce.autoReset,V=Et.enabled,it=Et.autoUpdate,K=Et.needsUpdate,Q=Et.type;se(),Ce.autoReset=T,Et.enabled=V,Et.autoUpdate=it,Et.needsUpdate=K,Et.type=Q}function Dt(T){le("WebGLRenderer: A WebGL context could not be created. Reason: ",T.statusMessage)}function Se(T){let V=T.target;V.removeEventListener("dispose",Se),Pe(V)}function Pe(T){bn(T),te.remove(T)}function bn(T){let V=te.get(T).programs;V!==void 0&&(V.forEach(function(it){lt.releaseProgram(it)}),T.isShaderMaterial&&lt.releaseShaderCache(T))}this.renderBufferDirect=function(T,V,it,K,Q,yt){V===null&&(V=de);let Vt=Q.isMesh&&Q.matrixWorld.determinantAffine()<0,Rt=Fn(T,V,it,K,Q);Lt.setMaterial(K,Vt);let Bt=it.index,Zt=1;if(K.wireframe===!0){if(Bt=$.getWireframeAttribute(it),Bt===void 0)return;Zt=2}let ie=it.drawRange,N=it.attributes.position,k=ie.start*Zt,q=(ie.start+ie.count)*Zt;yt!==null&&(k=Math.max(k,yt.start*Zt),q=Math.min(q,(yt.start+yt.count)*Zt)),Bt!==null?(k=Math.max(k,0),q=Math.min(q,Bt.count)):N!=null&&(k=Math.max(k,0),q=Math.min(q,N.count));let st=q-k;if(st<0||st===1/0)return;ft.setup(Q,K,Rt,it,Bt);let ht,ut=nt;if(Bt!==null&&(ht=S.get(Bt),ut=Mt,ut.setIndex(ht)),Q.isMesh)K.wireframe===!0?(Lt.setLineWidth(K.wireframeLinewidth*Kt()),ut.setMode(z.LINES)):ut.setMode(z.TRIANGLES);else if(Q.isLine){let Nt=K.linewidth;Nt===void 0&&(Nt=1),Lt.setLineWidth(Nt*Kt()),Q.isLineSegments?ut.setMode(z.LINES):Q.isLineLoop?ut.setMode(z.LINE_LOOP):ut.setMode(z.LINE_STRIP)}else Q.isPoints?ut.setMode(z.POINTS):Q.isSprite&&ut.setMode(z.TRIANGLES);if(Q.isBatchedMesh)if(ee.get("WEBGL_multi_draw"))ut.renderMultiDraw(Q._multiDrawStarts,Q._multiDrawCounts,Q._multiDrawCount);else{let Nt=Q._multiDrawStarts,mt=Q._multiDrawCounts,re=Q._multiDrawCount,Ht=Bt?S.get(Bt).bytesPerElement:1,Ie=te.get(K).currentProgram.getUniforms();for(let ae=0;ae<re;ae++)Ie.setValue(z,"_gl_DrawID",ae),ut.render(Nt[ae]/Ht,mt[ae])}else if(Q.isInstancedMesh)ut.renderInstances(k,st,Q.count);else if(it.isInstancedBufferGeometry){let Nt=it._maxInstanceCount!==void 0?it._maxInstanceCount:1/0,mt=Math.min(it.instanceCount,Nt);ut.renderInstances(k,st,mt)}else ut.render(k,st)};function cs(T,V,it,K){F!==null&&T.isNodeMaterial&&F.setObject(K,T),_t===!0&&at.setState(T,it,!1),T.transparent===!0&&T.side===vn&&T.forceSinglePass===!1?(T.side=ln,T.needsUpdate=!0,Oi(T,V,K),T.side=es,T.needsUpdate=!0,Oi(T,V,K),T.side=vn):Oi(T,V,K)}this.compile=function(T,V,it=null){it===null&&(it=T),F!==null&&F.renderStart(T,V,it),w=ot.get(it),w.init(V),y.push(w),it.traverseVisible(function(Q){Q.isLight&&Q.layers.test(V.layers)&&(w.pushLight(Q),Q.castShadow&&w.pushShadow(Q))}),T!==it&&T.traverseVisible(function(Q){Q.isLight&&Q.layers.test(V.layers)&&(w.pushLight(Q),Q.castShadow&&w.pushShadow(Q))}),w.setupLights(),F!==null&&F.updateLights(w.state.lightsArray),Ot=this.localClippingEnabled,_t=at.init(this.clippingPlanes,Ot),_t===!0&&at.setGlobalState(this.clippingPlanes,V),F!==null&&Et.render(w.state.shadowsArray,it,V);let K=new Set;return T.traverse(function(Q){if(!(Q.isMesh||Q.isPoints||Q.isLine||Q.isSprite))return;let yt=Q.material;if(yt)if(Array.isArray(yt))for(let Vt=0;Vt<yt.length;Vt++){let Rt=yt[Vt];cs(Rt,it,V,Q),K.add(Rt)}else cs(yt,it,V,Q),K.add(yt)}),w=y.pop(),F!==null&&F.renderEnd(),K},this.compileAsync=function(T,V,it=null){let K=this.compile(T,V,it);return new Promise(Q=>{function yt(){if(K.forEach(function(Vt){let Bt=te.get(Vt).currentProgram;(Bt===void 0||Bt.isReady())&&K.delete(Vt)}),K.size===0){Q(T);return}setTimeout(yt,10)}ee.get("KHR_parallel_shader_compile")!==null?yt():setTimeout(yt,10)})};let D=null;function J(T){D&&D(T)}function rt(){Qt.stop()}function gt(){Qt.start()}let Qt=new Gd;Qt.setAnimationLoop(J),typeof self<"u"&&Qt.setContext(self),this.setAnimationLoop=function(T){D=T,xt.setAnimationLoop(T),T===null?Qt.stop():Qt.start()},xt.addEventListener("sessionstart",rt),xt.addEventListener("sessionend",gt),this.render=function(T,V){if(V!==void 0&&V.isCamera!==!0){le("WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(C===!0)return;F!==null&&F.renderStart(T,V);let it=xt.enabled===!0&&xt.isPresenting===!0,K=E!==null&&(X===null||it)&&E.begin(A,X);if(T.matrixWorldAutoUpdate===!0&&T.updateMatrixWorld(),V.parent===null&&V.matrixWorldAutoUpdate===!0&&V.updateMatrixWorld(),xt.enabled===!0&&xt.isPresenting===!0&&(E===null||E.isCompositing()===!1)&&(xt.cameraAutoUpdate===!0&&xt.updateCamera(V),V=xt.getCamera()),T.isScene===!0&&T.onBeforeRender(A,T,V,X),w=ot.get(T,y.length),w.init(V),w.state.textureUnits=qt.getTextureUnits(),y.push(w),At.multiplyMatrices(V.projectionMatrix,V.matrixWorldInverse),V.isArrayCamera?bt.setFromArrayCamera(V):ct.setFromProjectionMatrix(At,Bn,V.reversedDepth),Ot=this.localClippingEnabled,_t=at.init(this.clippingPlanes,Ot),R=Pt.get(T,p.length),R.init(),p.push(R),this.info.render.frame++,xt.enabled===!0&&xt.isPresenting===!0){let Vt=A.xr.getDepthSensingMesh();Vt!==null&&ne(Vt,V,-1/0,A.sortObjects)}ne(T,V,0,A.sortObjects),R.finish(),F!==null&&F.updateLights(w.state.lightsArray),A.sortObjects===!0&&R.sort(Wt,ve),Xt=xt.enabled===!1||xt.isPresenting===!1||xt.hasDepthSensing()===!1,Xt&&P.addToRenderList(R,T),this.info.autoReset===!0&&this.info.reset(),_t===!0&&at.beginShadows();let Q=w.state.shadowsArray;if(Et.render(Q,T,V),_t===!0&&at.endShadows(),(K&&E.hasRenderPass())===!1){let Vt=R.opaque,Rt=R.transmissive;if(w.setupLights(),V.isArrayCamera){let Bt=V.cameras;if(Rt.length>0)for(let Zt=0,ie=Bt.length;Zt<ie;Zt++){let N=Bt[Zt];Oe(Vt,Rt,T,N)}Xt&&P.render(T);for(let Zt=0,ie=Bt.length;Zt<ie;Zt++){let N=Bt[Zt];Yt(R,T,N,N.viewport)}}else Rt.length>0&&Oe(Vt,Rt,T,V),Xt&&P.render(T),Yt(R,T,V)}X!==null&&U===0&&(qt.updateMultisampleRenderTarget(X),qt.updateRenderTargetMipmap(X)),K&&E.end(A),T.isScene===!0&&T.onAfterRender(A,T,V),ft.resetDefaultState(),B=-1,W=null,y.pop(),y.length>0?(w=y[y.length-1],qt.setTextureUnits(w.state.textureUnits),_t===!0&&at.setGlobalState(A.clippingPlanes,w.state.camera)):w=null,p.pop(),p.length>0?R=p[p.length-1]:R=null,F!==null&&F.renderEnd()};function ne(T,V,it,K){if(T.visible===!1)return;if(T.layers.test(V.layers)){if(T.isGroup)it=T.renderOrder;else if(T.isLOD)T.autoUpdate===!0&&T.update(V);else if(T.isLight)w.pushLight(T),T.castShadow&&w.pushShadow(T);else if(T.isSprite){let Vt=V.isArrayCamera?bt:ct;if(!T.frustumCulled||T.intersectsFrustum(Vt)){K&&Gt.setFromMatrixPosition(T.matrixWorld).applyMatrix4(At);let Rt=pt.update(T),Bt=T.material;Bt.visible&&R.push(T,Rt,Bt,it,Gt.z,null,V)}}else if(T.isMesh||T.isLine||T.isPoints){let Vt=V.isArrayCamera?bt:ct;if(!T.frustumCulled||T.intersectsFrustum(Vt)){let Rt=pt.update(T),Bt=T.material;if(K&&(T.boundingSphere!==void 0?(T.boundingSphere===null&&T.computeBoundingSphere(),Gt.copy(T.boundingSphere.center)):(Rt.boundingSphere===null&&Rt.computeBoundingSphere(),Gt.copy(Rt.boundingSphere.center)),Gt.applyMatrix4(T.matrixWorld).applyMatrix4(At)),Array.isArray(Bt)){let Zt=Rt.groups;for(let ie=0,N=Zt.length;ie<N;ie++){let k=Zt[ie],q=Bt[k.materialIndex];q&&q.visible&&R.push(T,Rt,q,it,Gt.z,k,V)}}else Bt.visible&&R.push(T,Rt,Bt,it,Gt.z,null,V)}}}let yt=T.children;for(let Vt=0,Rt=yt.length;Vt<Rt;Vt++)ne(yt[Vt],V,it,K)}function Yt(T,V,it,K){let{opaque:Q,transmissive:yt,transparent:Vt}=T;w.setupLightsView(it),_t===!0&&at.setGlobalState(A.clippingPlanes,it),K&&Lt.viewport(j.copy(K)),Q.length>0&&$e(Q,V,it),yt.length>0&&$e(yt,V,it),Vt.length>0&&$e(Vt,V,it),Lt.buffers.depth.setTest(!0),Lt.buffers.depth.setMask(!0),Lt.buffers.color.setMask(!0),Lt.setPolygonOffset(!1)}function Oe(T,V,it,K){if((it.isScene===!0?it.overrideMaterial:null)!==null)return;if(w.state.transmissionRenderTarget[K.id]===void 0){let k=ee.has("EXT_color_buffer_half_float")||ee.has("EXT_color_buffer_float");w.state.transmissionRenderTarget[K.id]=new An(1,1,{generateMipmaps:!0,type:k?Zn:Mn,minFilter:Ci,samples:Math.max(4,Re.samples),stencilBuffer:r,resolveDepthBuffer:!1,resolveStencilBuffer:!1,storeMultisampledDepthBuffer:!1,storeMultisampledStencilBuffer:!1,colorSpace:be.workingColorSpace})}let yt=w.state.transmissionRenderTarget[K.id],Vt=K.viewport||j;yt.setSize(Vt.z*A.transmissionResolutionScale,Vt.w*A.transmissionResolutionScale);let Rt=A.getRenderTarget(),Bt=A.getActiveCubeFace(),Zt=A.getActiveMipmapLevel();A.setRenderTarget(yt),A.getClearColor(Z),vt=A.getClearAlpha(),vt<1&&A.setClearColor(16777215,.5),A.clear(),Xt&&P.render(it);let ie=A.toneMapping;A.toneMapping=ai;let N=K.viewport;if(K.viewport!==void 0&&(K.viewport=void 0),w.setupLightsView(K),_t===!0&&at.setGlobalState(A.clippingPlanes,K),$e(T,it,K),qt.updateMultisampleRenderTarget(yt),qt.updateRenderTargetMipmap(yt),ee.has("WEBGL_multisampled_render_to_texture")===!1){let k=!1;for(let q=0,st=V.length;q<st;q++){let ht=V[q],{object:ut,geometry:Nt,material:mt,group:re}=ht;if(mt.side===vn&&ut.layers.test(K.layers)){let Ht=mt.side;mt.side=ln,mt.needsUpdate=!0,hs(ut,it,K,Nt,mt,re),mt.side=Ht,mt.needsUpdate=!0,k=!0}}k===!0&&(qt.updateMultisampleRenderTarget(yt),qt.updateRenderTargetMipmap(yt))}A.setRenderTarget(Rt,Bt,Zt),A.setClearColor(Z,vt),N!==void 0&&(K.viewport=N),A.toneMapping=ie}function $e(T,V,it){let K=V.isScene===!0?V.overrideMaterial:null;for(let Q=0,yt=T.length;Q<yt;Q++){let Vt=T[Q],{object:Rt,geometry:Bt,group:Zt}=Vt,ie=Vt.material;ie.allowOverride===!0&&K!==null&&(ie=K),Rt.layers.test(it.layers)&&hs(Rt,V,it,Bt,ie,Zt)}}function hs(T,V,it,K,Q,yt){F!==null&&Q.isNodeMaterial&&F.setObject(T,Q),T.onBeforeRender(A,V,it,K,Q,yt),T.modelViewMatrix.multiplyMatrices(it.matrixWorldInverse,T.matrixWorld),T.normalMatrix.getNormalMatrix(T.modelViewMatrix),Q.onBeforeRender(A,V,it,K,T,yt),Q.transparent===!0&&Q.side===vn&&Q.forceSinglePass===!1?(Q.side=ln,Q.needsUpdate=!0,A.renderBufferDirect(it,V,K,Q,T,yt),Q.side=es,Q.needsUpdate=!0,A.renderBufferDirect(it,V,K,Q,T,yt),Q.side=vn):A.renderBufferDirect(it,V,K,Q,T,yt),T.onAfterRender(A,V,it,K,Q,yt)}function Un(T){let V=0;for(let it of T)it.texture!==null&&V++;return V}function Oi(T,V,it){V.isScene!==!0&&(V=de);let K=te.get(T),Q=w.state.lights,yt=w.state.shadowsArray,Vt=Q.state.version,Rt=lt.getParameters(T,Q.state,yt,V,it,w.state.lightProbeGridArray),Bt=lt.getProgramCacheKey(Rt),Zt=K.programs;K.environment=T.isMeshStandardMaterial||T.isMeshLambertMaterial||T.isMeshPhongMaterial?V.environment:null,K.fog=V.fog;let ie=T.isMeshStandardMaterial||T.isMeshLambertMaterial&&!T.envMap||T.isMeshPhongMaterial&&!T.envMap;K.envMap=I.get(T.envMap||K.environment,ie),K.envMapRotation=K.environment!==null&&T.envMap===null?V.environmentRotation:T.envMapRotation,Zt===void 0&&(T.addEventListener("dispose",Se),Zt=new Map,K.programs=Zt,K.programVariants=new Map);let N=Zt.get(Bt);if(N!==void 0){if(K.currentProgram===N&&K.lightsStateVersion===Vt)return jo(T,Rt),N}else Rt.uniforms=lt.getUniforms(T),F!==null&&T.isNodeMaterial&&F.build(T,it,Rt),T.onBeforeCompile(Rt,A),N=lt.acquireProgram(Rt,Bt),Zt.set(Bt,N),K.uniforms=Rt.uniforms;let k=K.uniforms;return(!T.isShaderMaterial&&!T.isRawShaderMaterial||T.clipping===!0)&&(k.clippingPlanes=at.uniform),jo(T,Rt),K.needsLights=ta(T),K.lightsStateVersion=Vt,K.needsLights&&(k.ambientLightColor.value=Q.state.ambient,k.lightProbe.value=Q.state.probe,k.sunLights.value=Q.state.sun,k.sunLightShadows.value=Q.state.sunShadow,k.directionalLights.value=Q.state.directional,k.directionalLightShadows.value=Q.state.directionalShadow,k.spotLights.value=Q.state.spot,k.spotLightShadows.value=Q.state.spotShadow,k.rectAreaLights.value=Q.state.rectArea,k.ltc_1.value=Q.state.rectAreaLTC1,k.ltc_2.value=Q.state.rectAreaLTC2,k.pointLights.value=Q.state.point,k.pointLightShadows.value=Q.state.pointShadow,k.hemisphereLights.value=Q.state.hemi,k.sunShadowMatrix.value=Q.state.sunShadowMatrix,k.sunShadowCascade.value=Q.state.sunShadowCascade,k.directionalShadowMatrix.value=Q.state.directionalShadowMatrix,k.spotLightMatrix.value=Q.state.spotLightMatrix,k.spotLightMap.value=Q.state.spotLightMap,k.pointShadowMatrix.value=Q.state.pointShadowMatrix),K.numLightProbeGrids=Un(w.state.lightProbeGridArray),K.currentProgram=N,K.uniformsList=null,N}function Uc(T,V,it,K,Q){let yt=te.get(T),Vt=yt.currentProgram.id+","+K+","+Q,Rt=yt.programVariants.get(Vt);return Rt===void 0?(Rt=Oi(T,V,it),yt.programVariants.set(Vt,Rt)):(yt.currentProgram=Rt,yt.uniformsList=null,yt.outputColorSpace=K,yt.toneMapping=Q),Rt}function Cr(T){if(T.uniformsList===null){let V=T.currentProgram.getUniforms();T.uniformsList=xr.seqWithValue(V.seq,T.uniforms)}return T.uniformsList}function jo(T,V){let it=te.get(T);it.outputColorSpace=V.outputColorSpace,it.batching=V.batching,it.batchingColor=V.batchingColor,it.instancing=V.instancing,it.instancingColor=V.instancingColor,it.instancingMorph=V.instancingMorph,it.skinning=V.skinning,it.morphTargets=V.morphTargets,it.morphNormals=V.morphNormals,it.morphColors=V.morphColors,it.morphTargetsCount=V.morphTargetsCount,it.numClippingPlanes=V.numClippingPlanes,it.numIntersection=V.numClipIntersection,it.vertexAlphas=V.vertexAlphas,it.vertexTangents=V.vertexTangents,it.toneMapping=V.toneMapping}function Fn(T,V,it,K,Q){V.isScene!==!0&&(V=de),qt.resetTextureUnits();let yt=V.fog,Vt=K.isMeshStandardMaterial||K.isMeshLambertMaterial||K.isMeshPhongMaterial?V.environment:null,Rt=X===null?A.outputColorSpace:X.isXRRenderTarget===!0?X.texture.colorSpace:be.workingColorSpace,Bt=K.isMeshStandardMaterial||K.isMeshLambertMaterial&&!K.envMap||K.isMeshPhongMaterial&&!K.envMap,Zt=I.get(K.envMap||Vt,Bt),ie=K.vertexColors===!0&&!!it.attributes.color&&it.attributes.color.itemSize===4,N=!!it.attributes.tangent&&(!!K.normalMap||K.anisotropy>0),k=!!it.morphAttributes.position,q=!!it.morphAttributes.normal,st=!!it.morphAttributes.color,ht=ai;K.toneMapped&&(X===null||X.isXRRenderTarget===!0)&&(ht=A.toneMapping);let ut=it.morphAttributes.position||it.morphAttributes.normal||it.morphAttributes.color,Nt=ut!==void 0?ut.length:0,mt=te.get(K),re=w.state.lights;if(_t===!0&&(Ot===!0||T!==W)){let Ve=T===W&&K.id===B;at.setState(K,T,Ve)}let Ht=!1,Ie=!1;K.version===mt.__version?mt.needsLights&&mt.lightsStateVersion!==re.state.version||Q.isBatchedMesh&&mt.batching===!1||!Q.isBatchedMesh&&mt.batching===!0||Q.isBatchedMesh&&mt.batchingColor===!0&&Q._colorsTexture===null||Q.isBatchedMesh&&mt.batchingColor===!1&&Q._colorsTexture!==null||Q.isInstancedMesh&&mt.instancing===!1||!Q.isInstancedMesh&&mt.instancing===!0||Q.isSkinnedMesh&&mt.skinning===!1||!Q.isSkinnedMesh&&mt.skinning===!0||Q.isInstancedMesh&&mt.instancingColor===!0&&Q.instanceColor===null||Q.isInstancedMesh&&mt.instancingColor===!1&&Q.instanceColor!==null||Q.isInstancedMesh&&mt.instancingMorph===!0&&Q.morphTexture===null||Q.isInstancedMesh&&mt.instancingMorph===!1&&Q.morphTexture!==null||mt.envMap!==Zt||K.fog===!0&&mt.fog!==yt||mt.numClippingPlanes!==void 0&&(mt.numClippingPlanes!==at.numPlanes||mt.numIntersection!==at.numIntersection)||mt.vertexAlphas!==ie||mt.vertexTangents!==N||mt.morphTargets!==k||mt.morphNormals!==q||mt.morphColors!==st||mt.morphTargetsCount!==Nt||mt.numLightProbeGrids!==Un(w.state.lightProbeGridArray)?Ht=!0:(mt.outputColorSpace!==Rt||mt.toneMapping!==ht)&&(Ie=!0):(Ht=!0,mt.__version=K.version);let ae=mt.currentProgram;(Ht===!0||Ie===!0)&&(ae=Ie===!0?Uc(K,V,Q,Rt,ht):Oi(K,V,Q),F&&K.isNodeMaterial&&F.onUpdateProgram(K,ae,mt));let ze=!1,Be=!1,Ye=!1,xe=ae.getUniforms(),He=mt.uniforms;if(Lt.useProgram(ae.program)&&(ze=!0,Be=!0,Ye=!0),K.id!==B&&(B=K.id,Be=!0),ze||W!==T){Lt.buffers.depth.getReversed()&&T.reversedDepth!==!0&&(T._reversedDepth=!0,T.updateProjectionMatrix()),xe.setValue(z,"projectionMatrix",T.projectionMatrix),xe.setValue(z,"viewMatrix",T.matrixWorldInverse);let en=xe.map.cameraPosition;en!==void 0&&en.setValue(z,he.setFromMatrixPosition(T.matrixWorld)),Re.logarithmicDepthBuffer&&xe.setValue(z,"logDepthBufFC",2/(Math.log(T.far+1)/Math.LN2)),(K.isMeshPhongMaterial||K.isMeshToonMaterial||K.isMeshLambertMaterial||K.isMeshBasicMaterial||K.isMeshStandardMaterial||K.isShaderMaterial)&&xe.setValue(z,"isOrthographic",T.isOrthographicCamera===!0),W!==T&&(W=T,Be=!0,Ye=!0)}if(mt.needsLights&&(re.state.sunShadowMap.length>0&&xe.setValue(z,"sunShadowMap",re.state.sunShadowMap,qt),re.state.directionalShadowMap.length>0&&xe.setValue(z,"directionalShadowMap",re.state.directionalShadowMap,qt),re.state.spotShadowMap.length>0&&xe.setValue(z,"spotShadowMap",re.state.spotShadowMap,qt),re.state.pointShadowMap.length>0&&xe.setValue(z,"pointShadowMap",re.state.pointShadowMap,qt)),Q.isSkinnedMesh){xe.setOptional(z,Q,"bindMatrix"),xe.setOptional(z,Q,"bindMatrixInverse");let Ve=Q.skeleton;Ve&&(Ve.boneTexture===null&&Ve.computeBoneTexture(),xe.setValue(z,"boneTexture",Ve.boneTexture,qt))}Q.isBatchedMesh&&(xe.setOptional(z,Q,"batchingTexture"),xe.setValue(z,"batchingTexture",Q._matricesTexture,qt),xe.setOptional(z,Q,"batchingIdTexture"),xe.setValue(z,"batchingIdTexture",Q._indirectTexture,qt),xe.setOptional(z,Q,"batchingColorTexture"),Q._colorsTexture!==null&&xe.setValue(z,"batchingColorTexture",Q._colorsTexture,qt));let on=it.morphAttributes;if((on.position!==void 0||on.normal!==void 0||on.color!==void 0)&&tt.update(Q,it,ae),(Be||mt.receiveShadow!==Q.receiveShadow)&&(mt.receiveShadow=Q.receiveShadow,xe.setValue(z,"receiveShadow",Q.receiveShadow)),(K.isMeshStandardMaterial||K.isMeshLambertMaterial||K.isMeshPhongMaterial)&&K.envMap===null&&V.environment!==null&&(He.envMapIntensity.value=V.environmentIntensity),He.dfgLUT!==void 0&&(He.dfgLUT.value=Ky()),Be){if(xe.setValue(z,"toneMappingExposure",A.toneMappingExposure),mt.needsLights&&Hs(He,Ye),yt&&K.fog===!0&&Tt.refreshFogUniforms(He,yt),Tt.refreshMaterialUniforms(He,K,Ct,Ft,w.state.transmissionRenderTarget[T.id]),mt.needsLights&&mt.numLightProbeGrids>0){let Ve=v,en=0;for(let fi of w.state.lightProbeGridArray)fi.texture!==null&&(Ve.textures[en]=fi.texture,Ve.min[en]=fi.boundingBox.min,Ve.max[en]=fi.boundingBox.max,Ve.resolution[en]=fi.resolution,en++);for(let fi in Ve)Ve[fi].length=en;He.probesSH.value=Ve.textures,He.probesMin.value=Ve.min,He.probesMax.value=Ve.max,He.probesResolution.value=Ve.resolution}xr.upload(z,Cr(mt),He,qt)}if(K.isShaderMaterial&&K.uniformsNeedUpdate===!0&&(xr.upload(z,Cr(mt),He,qt),K.uniformsNeedUpdate=!1),K.isSpriteMaterial&&xe.setValue(z,"center",Q.center),xe.setValue(z,"modelViewMatrix",Q.modelViewMatrix),xe.setValue(z,"normalMatrix",Q.normalMatrix),xe.setValue(z,"modelMatrix",Q.matrixWorld),K.uniformsGroups!==void 0){let Ve=K.uniformsGroups;for(let en=0,fi=Ve.length;en<fi;en++){let Fu=Ve[en];$t.update(Fu,ae),$t.bind(Fu,ae)}}return ae}function Hs(T,V){T.ambientLightColor.needsUpdate=V,T.lightProbe.needsUpdate=V,T.sunLights.needsUpdate=V,T.sunLightShadows.needsUpdate=V,T.directionalLights.needsUpdate=V,T.directionalLightShadows.needsUpdate=V,T.pointLights.needsUpdate=V,T.pointLightShadows.needsUpdate=V,T.spotLights.needsUpdate=V,T.spotLightShadows.needsUpdate=V,T.rectAreaLights.needsUpdate=V,T.hemisphereLights.needsUpdate=V}function ta(T){return T.isMeshLambertMaterial||T.isMeshToonMaterial||T.isMeshPhongMaterial||T.isMeshStandardMaterial||T.isShadowMaterial||T.isShaderMaterial&&T.lights===!0}this.getActiveCubeFace=function(){return G},this.getActiveMipmapLevel=function(){return U},this.getRenderTarget=function(){return X},this.setRenderTargetTextures=function(T,V,it){let K=te.get(T);K.__autoAllocateDepthBuffer=T.resolveDepthBuffer===!1,K.__autoAllocateDepthBuffer===!1&&(K.__useRenderToTexture=!1),te.get(T.texture).__webglTexture=V,te.get(T.depthTexture).__webglTexture=K.__autoAllocateDepthBuffer?void 0:it,K.__hasExternalTextures=!0},this.setRenderTargetFramebuffer=function(T,V){let it=te.get(T);it.__webglFramebuffer=V,it.__useDefaultFramebuffer=V===void 0},this.setRenderTarget=function(T,V=0,it=0){X=T,G=V,U=it;let K=null,Q=!1,yt=!1;if(T){let Rt=te.get(T);if(Rt.__useDefaultFramebuffer!==void 0){Lt.bindFramebuffer(z.FRAMEBUFFER,Rt.__webglFramebuffer),j.copy(T.viewport),dt.copy(T.scissor),It=T.scissorTest,Lt.viewport(j),Lt.scissor(dt),Lt.setScissorTest(It),B=-1;return}else if(Rt.__webglFramebuffer===void 0)qt.setupRenderTarget(T);else if(Rt.__hasExternalTextures)qt.rebindTextures(T,te.get(T.texture).__webglTexture,te.get(T.depthTexture).__webglTexture);else if(T.depthBuffer){let ie=T.depthTexture;if(Rt.__boundDepthTexture!==ie){if(ie!==null&&te.has(ie)&&(T.width!==ie.image.width||T.height!==ie.image.height))throw new Error("THREE.WebGLRenderer: Attached DepthTexture is initialized to the incorrect size.");qt.setupDepthRenderbuffer(T)}}let Bt=T.texture;(Bt.isData3DTexture||Bt.isDataArrayTexture||Bt.isCompressedArrayTexture)&&(yt=!0);let Zt=te.get(T).__webglFramebuffer;T.isWebGLCubeRenderTarget?(Array.isArray(Zt[V])?K=Zt[V][it]:K=Zt[V],Q=!0):T.samples>0&&qt.useMultisampledRTT(T)===!1?K=te.get(T).__webglMultisampledFramebuffer:Array.isArray(Zt)?K=Zt[it]:K=Zt,j.copy(T.viewport),dt.copy(T.scissor),It=T.scissorTest}else j.copy(Jt).multiplyScalar(Ct).floor(),dt.copy(ce).multiplyScalar(Ct).floor(),It=fe;if(it!==0&&(K=H),Lt.bindFramebuffer(z.FRAMEBUFFER,K)&&Lt.drawBuffers(T,K),Lt.viewport(j),Lt.scissor(dt),Lt.setScissorTest(It),Q){let Rt=te.get(T.texture);z.framebufferTexture2D(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_CUBE_MAP_POSITIVE_X+V,Rt.__webglTexture,it)}else if(yt){let Rt=V;for(let Bt=0;Bt<T.textures.length;Bt++){let Zt=te.get(T.textures[Bt]);z.framebufferTextureLayer(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0+Bt,Zt.__webglTexture,it,Rt)}}else if(T!==null&&it!==0){let Rt=te.get(T.texture);z.framebufferTexture2D(z.FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,Rt.__webglTexture,it)}B=-1};function us(T){let V=te.get(T);return(V.__readFormat!==T.format||V.__readType!==T.type)&&(V.__readFormat=T.format,V.__readType=T.type,V.__formatReadable=Re.textureFormatReadable(T.format),V.__typeReadable=Re.textureTypeReadable(T.type)),V}this.readRenderTargetPixels=function(T,V,it,K,Q,yt,Vt,Rt=0){if(!(T&&T.isWebGLRenderTarget)){le("WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let Bt=te.get(T).__webglFramebuffer;if(T.isWebGLCubeRenderTarget&&Vt!==void 0&&(Bt=Bt[Vt],Array.isArray(Bt)&&(Bt=Bt[0])),Bt){Lt.bindFramebuffer(z.FRAMEBUFFER,Bt);try{let Zt=T.textures[Rt],ie=Zt.format,N=Zt.type;T.textures.length>1&&z.readBuffer(z.COLOR_ATTACHMENT0+Rt);let k=us(Zt);if(k.__formatReadable===!1){le("WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(k.__typeReadable===!1){le("WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}V>=0&&V<=T.width-K&&it>=0&&it<=T.height-Q&&z.readPixels(V,it,K,Q,St.convert(ie),St.convert(N),yt)}finally{let Zt=X!==null?te.get(X).__webglFramebuffer:null;Lt.bindFramebuffer(z.FRAMEBUFFER,Zt)}}},this.readRenderTargetPixelsAsync=async function(T,V,it,K,Q,yt,Vt,Rt=0){if(!(T&&T.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let Bt=te.get(T).__webglFramebuffer;if(T.isWebGLCubeRenderTarget&&Vt!==void 0&&(Bt=Bt[Vt],Array.isArray(Bt)&&(Bt=Bt[0])),Bt)if(V>=0&&V<=T.width-K&&it>=0&&it<=T.height-Q){Lt.bindFramebuffer(z.FRAMEBUFFER,Bt);let Zt=T.textures[Rt],ie=Zt.format,N=Zt.type;T.textures.length>1&&z.readBuffer(z.COLOR_ATTACHMENT0+Rt);let k=us(Zt);if(k.__formatReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(k.__typeReadable===!1)throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");let q=z.createBuffer();z.bindBuffer(z.PIXEL_PACK_BUFFER,q),z.bufferData(z.PIXEL_PACK_BUFFER,yt.byteLength,z.STREAM_READ),z.readPixels(V,it,K,Q,St.convert(ie),St.convert(N),0),z.bindBuffer(z.PIXEL_PACK_BUFFER,null);let st=X!==null?te.get(X).__webglFramebuffer:null;Lt.bindFramebuffer(z.FRAMEBUFFER,st);let ht=z.fenceSync(z.SYNC_GPU_COMMANDS_COMPLETE,0);return z.flush(),await hd(z,ht,4),z.bindBuffer(z.PIXEL_PACK_BUFFER,q),z.getBufferSubData(z.PIXEL_PACK_BUFFER,0,yt),z.bindBuffer(z.PIXEL_PACK_BUFFER,null),z.deleteBuffer(q),z.deleteSync(ht),yt}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")},this.copyFramebufferToTexture=function(T,V=null,it=0){let K=Math.pow(2,-it),Q=Math.floor(T.image.width*K),yt=Math.floor(T.image.height*K),Vt=V!==null?V.x:0,Rt=V!==null?V.y:0;qt.setTexture2D(T,0),z.copyTexSubImage2D(z.TEXTURE_2D,it,0,0,Vt,Rt,Q,yt),Lt.unbindTexture()},this.copyTextureToTexture=function(T,V,it=null,K=null,Q=0,yt=0){let Vt,Rt,Bt,Zt,ie,N,k,q,st,ht=T.isCompressedTexture?T.mipmaps[yt]:T.image;if(it!==null)Vt=it.max.x-it.min.x,Rt=it.max.y-it.min.y,Bt=it.isBox3?it.max.z-it.min.z:1,Zt=it.min.x,ie=it.min.y,N=it.isBox3?it.min.z:0;else{let xe=Math.pow(2,-Q);Vt=Math.floor(ht.width*xe),Rt=Math.floor(ht.height*xe),T.isDataArrayTexture?Bt=ht.depth:T.isData3DTexture?Bt=Math.floor(ht.depth*xe):Bt=1,Zt=0,ie=0,N=0}K!==null?(k=K.x,q=K.y,st=K.z):(k=0,q=0,st=0);let ut=St.convert(V.format),Nt=St.convert(V.type),mt;V.isData3DTexture?(qt.setTexture3D(V,0),mt=z.TEXTURE_3D):V.isDataArrayTexture||V.isCompressedArrayTexture?(qt.setTexture2DArray(V,0),mt=z.TEXTURE_2D_ARRAY):(qt.setTexture2D(V,0),mt=z.TEXTURE_2D),Lt.activeTexture(z.TEXTURE0),Lt.pixelStorei(z.UNPACK_FLIP_Y_WEBGL,V.flipY),Lt.pixelStorei(z.UNPACK_PREMULTIPLY_ALPHA_WEBGL,V.premultiplyAlpha),Lt.pixelStorei(z.UNPACK_ALIGNMENT,V.unpackAlignment);let re=Lt.getParameter(z.UNPACK_ROW_LENGTH),Ht=Lt.getParameter(z.UNPACK_IMAGE_HEIGHT),Ie=Lt.getParameter(z.UNPACK_SKIP_PIXELS),ae=Lt.getParameter(z.UNPACK_SKIP_ROWS),ze=Lt.getParameter(z.UNPACK_SKIP_IMAGES);Lt.pixelStorei(z.UNPACK_ROW_LENGTH,ht.width),Lt.pixelStorei(z.UNPACK_IMAGE_HEIGHT,ht.height),Lt.pixelStorei(z.UNPACK_SKIP_PIXELS,Zt),Lt.pixelStorei(z.UNPACK_SKIP_ROWS,ie),Lt.pixelStorei(z.UNPACK_SKIP_IMAGES,N);let Be=T.isDataArrayTexture||T.isData3DTexture,Ye=V.isDataArrayTexture||V.isData3DTexture;if(T.isDepthTexture){let xe=te.get(T),He=te.get(V),on=te.get(xe.__renderTarget),Ve=te.get(He.__renderTarget);Lt.bindFramebuffer(z.READ_FRAMEBUFFER,on.__webglFramebuffer),Lt.bindFramebuffer(z.DRAW_FRAMEBUFFER,Ve.__webglFramebuffer);for(let en=0;en<Bt;en++)Be&&(z.framebufferTextureLayer(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,te.get(T).__webglTexture,Q,N+en),z.framebufferTextureLayer(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,te.get(V).__webglTexture,yt,st+en)),z.blitFramebuffer(Zt,ie,Zt+Vt,ie+Rt,k,q,k+Vt,q+Rt,z.DEPTH_BUFFER_BIT,z.NEAREST);Lt.bindFramebuffer(z.READ_FRAMEBUFFER,null),Lt.bindFramebuffer(z.DRAW_FRAMEBUFFER,null)}else if(Q!==0||T.isRenderTargetTexture||te.has(T)){let xe=te.get(T),He=te.get(V);Lt.bindFramebuffer(z.READ_FRAMEBUFFER,L),Lt.bindFramebuffer(z.DRAW_FRAMEBUFFER,O);for(let on=0;on<Bt;on++)Be?z.framebufferTextureLayer(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,xe.__webglTexture,Q,N+on):z.framebufferTexture2D(z.READ_FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,xe.__webglTexture,Q),Ye?z.framebufferTextureLayer(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,He.__webglTexture,yt,st+on):z.framebufferTexture2D(z.DRAW_FRAMEBUFFER,z.COLOR_ATTACHMENT0,z.TEXTURE_2D,He.__webglTexture,yt),Q!==0?z.blitFramebuffer(Zt,ie,Zt+Vt,ie+Rt,k,q,k+Vt,q+Rt,z.COLOR_BUFFER_BIT,z.NEAREST):Ye?z.copyTexSubImage3D(mt,yt,k,q,st+on,Zt,ie,Vt,Rt):z.copyTexSubImage2D(mt,yt,k,q,Zt,ie,Vt,Rt);Lt.bindFramebuffer(z.READ_FRAMEBUFFER,null),Lt.bindFramebuffer(z.DRAW_FRAMEBUFFER,null)}else Ye?T.isDataTexture||T.isData3DTexture?z.texSubImage3D(mt,yt,k,q,st,Vt,Rt,Bt,ut,Nt,ht.data):V.isCompressedArrayTexture?z.compressedTexSubImage3D(mt,yt,k,q,st,Vt,Rt,Bt,ut,ht.data):z.texSubImage3D(mt,yt,k,q,st,Vt,Rt,Bt,ut,Nt,ht):T.isDataTexture?z.texSubImage2D(z.TEXTURE_2D,yt,k,q,Vt,Rt,ut,Nt,ht.data):T.isCompressedTexture?z.compressedTexSubImage2D(z.TEXTURE_2D,yt,k,q,ht.width,ht.height,ut,ht.data):z.texSubImage2D(z.TEXTURE_2D,yt,k,q,Vt,Rt,ut,Nt,ht);Lt.pixelStorei(z.UNPACK_ROW_LENGTH,re),Lt.pixelStorei(z.UNPACK_IMAGE_HEIGHT,Ht),Lt.pixelStorei(z.UNPACK_SKIP_PIXELS,Ie),Lt.pixelStorei(z.UNPACK_SKIP_ROWS,ae),Lt.pixelStorei(z.UNPACK_SKIP_IMAGES,ze),yt===0&&V.generateMipmaps===!0&&V.mipmapsAutoUpdate===!0&&z.generateMipmap(mt),Lt.unbindTexture()},this.initRenderTarget=function(T){te.get(T).__webglFramebuffer===void 0&&qt.setupRenderTarget(T)},this.initTexture=function(T){T.isCubeTexture?qt.setTextureCube(T,0):T.isData3DTexture?qt.setTexture3D(T,0):T.isDataArrayTexture||T.isCompressedArrayTexture?qt.setTexture2DArray(T,0):qt.setTexture2D(T,0),Lt.unbindTexture()},this.resetState=function(){G=0,U=0,X=null,Lt.reset(),ft.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Bn}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(t){this._outputColorSpace=t;let e=this.getContext();e.drawingBufferColorSpace=be._getDrawingBufferColorSpace(t),e.unpackColorSpace=be._getUnpackColorSpace()}};var rc=class extends Yi{constructor(){super(),this.name="RoomEnvironment",this.position.y=-3.5;let t=new Yn;t.deleteAttribute("uv");let e=new oi({side:ln}),i=new oi,s=new Mo(16777215,900,28,2);s.position.set(.418,16.199,.3),this.add(s);let r=new Te(t,e);r.position.set(-.757,13.219,.717),r.scale.set(31.713,28.305,28.591),this.add(r);let o=new ys(t,i,6),a=new Qe;a.position.set(-10.906,2.009,1.846),a.rotation.set(0,-.195,0),a.scale.set(2.328,7.905,4.651),a.updateMatrix(),o.setMatrixAt(0,a.matrix),a.position.set(-5.607,-.754,-.758),a.rotation.set(0,.994,0),a.scale.set(1.97,1.534,3.955),a.updateMatrix(),o.setMatrixAt(1,a.matrix),a.position.set(6.167,.857,7.803),a.rotation.set(0,.561,0),a.scale.set(3.927,6.285,3.687),a.updateMatrix(),o.setMatrixAt(2,a.matrix),a.position.set(-2.017,.018,6.124),a.rotation.set(0,.333,0),a.scale.set(2.002,4.566,2.064),a.updateMatrix(),o.setMatrixAt(3,a.matrix),a.position.set(2.291,-.756,-2.621),a.rotation.set(0,-.286,0),a.scale.set(1.546,1.552,1.496),a.updateMatrix(),o.setMatrixAt(4,a.matrix),a.position.set(-2.193,-.369,-5.547),a.rotation.set(0,.516,0),a.scale.set(3.875,3.487,2.986),a.updateMatrix(),o.setMatrixAt(5,a.matrix),this.add(o);let l=new Te(t,Mr(50));l.position.set(-16.116,14.37,8.208),l.scale.set(.1,2.428,2.739),this.add(l);let c=new Te(t,Mr(50));c.position.set(-16.109,18.021,-8.207),c.scale.set(.1,2.425,2.751),this.add(c);let h=new Te(t,Mr(17));h.position.set(14.904,12.198,-1.832),h.scale.set(.15,4.265,6.331),this.add(h);let d=new Te(t,Mr(43));d.position.set(-.462,8.89,14.52),d.scale.set(4.38,5.441,.088),this.add(d);let u=new Te(t,Mr(20));u.position.set(3.235,11.486,-12.541),u.scale.set(2.5,2,.1),this.add(u);let f=new Te(t,Mr(100));f.position.set(0,20,0),f.scale.set(1,.1,1),this.add(f)}dispose(){let t=new Set;this.traverse(e=>{e.isMesh&&(t.add(e.geometry),t.add(e.material))});for(let e of t)e.dispose()}};function Mr(n){return new bs({color:0,emissive:16777215,emissiveIntensity:n})}var me=.028575,Sn=1.27,Pn=.635;var In=-.635,Ds=.635,Ps={ball:.95,rail:.8,slide:.2,roll:.01,spin:10.9,grip:.2,keep:.3},ap=8.6,jd=9.81,rn=2*.028575,lc=rn*rn,oc=.028575*.028575,tp=1e-9,Is=1/200,ep=526e6,np=.163,jy=.0365,ac=2e-6,ip=6e-4,cc=.788010753606722,hc=.6156614753256583,sp=.2419218955996677,rp=.9702957262759965,Bo=.1159/Math.sqrt(2),tv=.1286/2,uc=.105,op=.09,xn=[],lp=.058,ev=Bo/Math.sqrt(2)-.0254-lp,cp=.055,nv=.005+cp;for(let n of[1,-1])for(let t of[-1,0,1])if(t){let e=-ev/Math.sqrt(2);xn.push({x:t*(1.27+e),y:n*(.635+e),r:lp})}else xn.push({x:0,y:n*(.635+nv),r:cp});var fc=[],zo=[];function ko(n,t,e,i,s,r,o){let a=e-n,l=i-t,c=Math.sqrt(a*a+l*l);fc.push({ax:n,ay:t,tx:a/c,ty:l/c,l:c,nx:s,ny:r,nose:!!o})}for(let n of[1,-1]){let t=n*.635;for(let e of[1,-1]){let i=e*tv,s=e*(1.27-Bo);ko(i,t,s,t,0,-n,1),zo.push([i,t],[s,t]),ko(i,t,i-e*op*sp,t+n*op*rp,-e*rp,-n*sp),ko(s,t,s+e*uc*cc,t+n*uc*hc,e*hc,-n*cc)}}for(let n of[1,-1]){let t=n*1.27;ko(t,-(.635-Bo),t,.635-Bo,-n,0,1);for(let e of[1,-1]){let i=e*(.635-Bo);zo.push([t,i]),ko(t,i,t+n*uc*hc,i+e*uc*cc,-n*cc,e*hc)}}function hp(n=12e-5){let t=[],e=rn+n,i=e*Math.sqrt(3)/2;for(let s=0;s<5;s++)for(let r=0;r<=s;r++)t.push([.635+s*i,(r-s/2)*e]);return t}var pu=[-.635-.12,0],iv=n=>n<0?-n:n,Li=class n{constructor(t,e){this.n=16,this.t=0,this.steps=0,this.b=[];for(let s=0;s<16;s++)this.b.push(t[s]?{i:s,on:!0,x:t[s][0],y:t[s][1],vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1}:{i:s,on:!1,x:0,y:0,vx:0,vy:0,wx:0,wy:0,wz:0,mv:!1});this.ev=[],this.first=null,this.crossed=!1,this.rail=!1,this.railed=0,this.pots=[],this.hits=0;let i=this.b[0];if(this.crossed=i.on&&i.x>-.635+tp,e&&i.on){let s=Math.sqrt(e.x*e.x+e.y*e.y)||1,r=e.x/s,o=e.y/s,a=e.v;i.vx=r*a,i.vy=o*a;let l=2.5*a/.028575;i.wy=r*l*e.b,i.wx=-o*l*e.b,i.wz=l*e.a,i.mv=!0}}get moving(){for(let t of this.b)if(t.on&&(t.vx!==0||t.vy!==0||t.wx!==0||t.wy!==0))return!0;return!1}energy(){let t=0;for(let e of this.b)e.on&&(t+=.5*(e.vx*e.vx+e.vy*e.vy)+.2*oc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz));return t}note(t,e){this.ev.push({k:t,t:this.t,...e})}friction(t,e){let i=t.vx-.028575*t.wy,s=t.vy+.028575*t.wx,r=Math.sqrt(i*i+s*s),o=Ps.slide*jd*e,a=e;if(r>1e-7){let c=3.5*o,h=c>=r?1:c/r,d=2/7*h;t.vx-=d*i,t.vy-=d*s,t.wy+=d*2.5*i/.028575,t.wx-=d*2.5*s/.028575,a=c>=r?e*(1-r/c):0}if(a>0){let c=Math.sqrt(t.vx*t.vx+t.vy*t.vy),h=Ps.roll*jd*a;if(c<=h)t.vx=t.vy=t.wx=t.wy=0;else{let d=1-h/c;t.vx*=d,t.vy*=d,t.wy=t.vx/.028575,t.wx=-t.vy/.028575}}let l=Ps.spin*e;t.wz=iv(t.wz)<=l?0:t.wz>0?t.wz-l:t.wz+l,t.vx===0&&t.vy===0&&t.wx===0&&t.wy===0&&t.wz===0&&(t.mv=!1)}static touch(t,e,i,s,r,o){let a=t*i+e*s;if(a>=-1e-10)return-1;let l=i*i+s*s,c=t*t+e*e-r;if(c<=0)return 0;let h=a*a-l*c;if(h<0)return-1;let d=c/(-a+Math.sqrt(h));return d<=o?d:-1}next(t){let e=t,i=null,s=this.b;for(let r=0;r<16;r++){let o=s[r];if(!o.on)continue;let a=o.vx!==0||o.vy!==0;for(let l=r+1;l<16;l++){let c=s[l];if(!c.on||!a&&c.vx===0&&c.vy===0)continue;let h=c.x-o.x,d=c.y-o.y,u=c.vx-o.vx,f=c.vy-o.vy,_=n.touch(h,d,u,f,lc,e);_>=0&&(_<e||!i)&&(e=_,i={k:"b",p:o,q:c})}if(a){for(let l=0;l<6;l++){let c=xn[l],h=o.x-c.x,d=o.y-c.y,u=n.touch(h,d,o.vx,o.vy,c.r*c.r,e);u>=0&&(u<e||!i)&&(e=u,i={k:"p",p:o,h:l})}if(o.x<1.27-rn&&o.x>rn-1.27&&o.y<.635-rn&&o.y>rn-.635){let l=o.x+o.vx*e,c=o.y+o.vy*e;if(l<1.27-rn&&l>rn-1.27&&c<.635-rn&&c>rn-.635)continue}for(let l of fc){let c=o.vx*l.nx+o.vy*l.ny;if(c>=0)continue;let h=o.x-l.ax,d=o.y-l.ay,u=h*l.nx+d*l.ny;if(u<-.028575)continue;let f=(u-.028575)/-c;if(f<0&&(f=0),f>e)continue;let _=(h+o.vx*f)*l.tx+(d+o.vy*f)*l.ty;_<0||_>l.l||(f<e||!i)&&(e=f,i={k:"c",p:o,nx:l.nx,ny:l.ny})}for(let l of zo){let c=o.x-l[0],h=o.y-l[1],d=n.touch(c,h,o.vx,o.vy,oc,e);d>=0&&(d<e||!i)&&(e=d,i={k:"c",p:o,c:l})}}}return i?[e,i]:null}advance(t){for(let e of this.b)e.on&&(e.x+=e.vx*t,e.y+=e.vy*t,e.i===0&&e.x>-.635+tp&&(this.crossed||(this.crossed=this.first===null)))}solve(t){let e=t.p;if(t.k==="p"){e.on=!1,e.mv=!1,this.pots.push({b:e.i,p:t.h}),this.note("pot",{b:e.i,p:t.h,v:Math.sqrt(e.vx*e.vx+e.vy*e.vy),x:e.x,y:e.y,vx:e.vx,vy:e.vy}),e.vx=e.vy=e.wx=e.wy=e.wz=0;return}if(t.k==="b"){let x=t.q;if((e.i===0||x.i===0)&&this.first===null&&(this.first=e.i===0?x.i:e.i,this.firstOk=this.crossed),this.sh<24&&this.shock(e,x))return;let M=x.x-e.x,v=x.y-e.y,R=Math.sqrt(M*M+v*v);M/=R,v/=R;let w=(x.vx-e.vx)*M+(x.vy-e.vy)*v;if(w>=0)return;let p=w>-.004?0:Ps.ball,y=-(1+p)*w/2;e.vx-=y*M,e.vy-=y*v,x.vx+=y*M,x.vy+=y*v,e.mv=x.mv=!0,this.hits++,w<-.01&&this.note("hit",{v:-w,x:e.x,y:e.y,a:e.i,b:x.i});return}let{nx:i,ny:s}=t;if(t.c){i=e.x-t.c[0],s=e.y-t.c[1];let x=Math.sqrt(i*i+s*s);i/=x,s/=x}let r=e.vx*i+e.vy*s;if(r>=0)return;let o=r>-.01?0:Ps.rail,a=-(1+o)*r,l=-s,c=i,h=.5*(e.vx*e.vx+e.vy*e.vy)+.2*oc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);e.vx+=a*i,e.vy+=a*s;let d=e.vx*l+e.vy*c-.028575*e.wz,u=-2/7*d,f=Ps.grip*a;u>f?u=f:u<-f&&(u=-f),e.vx+=u*l,e.vy+=u*c,e.wz-=2.5*u/.028575;let _=e.vx*i+e.vy*s,b=e.wx*i+e.wy*s,m=Ps.keep*_/.028575;e.wx=b*i+m*-s,e.wy=b*s+m*i;let g=.5*(e.vx*e.vx+e.vy*e.vy)+.2*oc*(e.wx*e.wx+e.wy*e.wy+e.wz*e.wz);if(g>h){let x=Math.sqrt(h/g);e.vx*=x,e.vy*=x,e.wx*=x,e.wy*=x,e.wz*=x}e.i&&(this.railed|=1<<e.i),this.first!==null&&(this.rail=!0),r<-.02&&this.note("rail",{v:-r,x:e.x,y:e.y,b:e.i})}shock(t,e){let i=[t,e],s=(rn+ip)*(rn+ip),r=[];for(let x=0;x<i.length;x++)for(let M of this.b)if(M.on&&!i.includes(M)){let v=M.x-i[x].x,R=M.y-i[x].y;v*v+R*R<s&&i.push(M)}if(i.length<3)return!1;this.sh++,i.sort((x,M)=>x.i-M.i);let o=i.length,a=i.map(x=>x.x),l=i.map(x=>x.y),c=i.map(x=>x.vx),h=i.map(x=>x.vy),d=Array(o).fill(0),u=Array(o).fill(0),f=0;for(let x=0;x<o;x++){f+=c[x]*c[x]+h[x]*h[x];for(let M=x+1;M<o;M++){let v=a[M]-a[x],R=l[M]-l[x];v*v+R*R<(rn+.02)*(rn+.02)&&r.push([x,M,0])}}let _=jy*Math.sqrt(np/2*ep),b=0;for(let x=0;x<4e3&&b<60;x++){let M=!1;for(let v=0;v<o;v++)d[v]=u[v]=0;for(let v of r){let[R,w]=v,p=a[w]-a[R],y=l[w]-l[R],E=p*p+y*y;if(E>=lc)continue;let A=Math.sqrt(E),C=rn-A,F=p/A,H=y/A,L=(c[w]-c[R])*F+(h[w]-h[R])*H,O=Math.sqrt(C),G=ep*C*O-_*Math.sqrt(O)*L;G<0&&(G=0),(G>0||L<0)&&(M=!0),L<-v[2]&&(v[2]=-L),G/=np,d[R]-=G*F,u[R]-=G*H,d[w]+=G*F,u[w]+=G*H}for(let v=0;v<o;v++)c[v]+=d[v]*ac,h[v]+=u[v]*ac,a[v]+=c[v]*ac,l[v]+=h[v]*ac;b=M?0:b+1}let m=0;for(let x=0;x<o;x++)m+=c[x]*c[x]+h[x]*h[x];let g=m>f?Math.sqrt(f/m):1;i.forEach((x,M)=>{let v=c[M]*g-x.vx,R=h[M]*g-x.vy;v*v+R*R>1e-12&&(x.vx=c[M]*g,x.vy=h[M]*g,x.mv=!0)});for(let[x,M,v]of r)if(v>.01){this.hits++;let R=i[x],w=i[M];this.note("hit",{v,x:R.x,y:R.y,a:R.i,b:w.i})}return!0}step(){for(let i of this.b)i.on&&i.mv&&this.friction(i,Is);let t=Is,e=0;for(this.sh=0;t>0;){let i=this.next(t);if(!i){this.advance(t),this.t+=t;break}if(this.advance(i[0]),this.t+=i[0],t-=i[0],this.solve(i[1]),++e>600){this.over=!0;for(let s of this.b)s.on&&(s.vx*=.5,s.vy*=.5);if(e>900)break}}this.relax(),this.steps++,this.t=this.steps*Is}relax(){let t=this.b;for(let e=0;e<16;e++)for(let i=e+1;i<16;i++){let s=t[e],r=t[i];if(!s.on||!r.on||!s.mv&&!r.mv)continue;let o=r.x-s.x,a=r.y-s.y,l=o*o+a*a;if(l<lc&&l>0){let c=Math.sqrt(l),h=(rn-c)/c*.5+1e-12;s.mv&&(s.x-=o*h,s.y-=a*h),r.mv&&(r.x+=o*h,r.y+=a*h)}}}run(t=12e3){for(;this.moving&&this.steps<t;)this.step();return this.result()}places(){return this.b.map(t=>t.on?[t.x,t.y]:null)}result(){let t=0;for(let e=1;e<16;e++)this.railed&1<<e&&t++;return{b:this.places(),first:this.first,ok:this.firstOk!==!1,rail:this.rail,railed:t,pots:this.pots.map(e=>[e.b,e.p]),off:[],steps:this.steps}}},dc=(n,t)=>new Li(n,t).run();function Ls(n,t,e,i=0){for(let s=0;s<16;s++)if(s!==i&&n[s]){let r=n[s][0]-t,o=n[s][1]-e;if(r*r+o*o<lc+1e-7)return!1}return!0}function mu(n,t,e){return n>=-1.27+.028675&&n<=(e?-.635:1.27-.028675)&&t>=-.635+.028675&&t<=.635-.028675}function Ho(n,t,e,i,s=0){let o=-1.241275,a=i?-.635:1.27-.028725,l=.635-.028725,c=_=>_<o?o:_>a?a:_,h=_=>_<-l?-l:_>l?l:_;if(t=c(t),e=h(e),Ls(n,t,e,s))return[t,e];let d=null,u=1e9,f=rn+2e-4;for(let _=1;_<60&&!d;_++)for(let b=0;b<24;b++){let m=b/6|0,g=b%6/3-1,x=_*.006,M=c(t+x*(m===0?1:m===1?-g:m===2?-1:g)),v=h(e+x*(m===0?g:m===1?1:m===2?-g:-1)),R=(M-t)*(M-t)+(v-e)*(v-e);R<u&&Ls(n,M,v,s)&&(u=R,d=[M,v])}return d??[t,e]}function up(n,t){for(let e=0;e<400;e++){let i=.635+e*.002;if(i>1.27-.028575-1e-4)break;if(Ls(n,i,0,t))return[i,0]}for(let e=1;e<600;e++){let i=.635-e*.002;if(Ls(n,i,0,t))return[i,0]}return[.635,0]}var ov=["#f6f1e4","#f4c021","#1d4fb8","#d0281f","#5a2a8c","#ee7416","#0f7a45","#7d1a24","#15161a"],mc=n=>ov[n>8?n-8:n],av=[.0262,.0205,.022],lv=[.0198,.0185,.0163],gu=.145,Sr=.045,br=.046,fp=.0363,Je=1.27+gu,Ke=.635+gu,Ae=(n,t,e=0)=>new Y(n,e,-t),Go=(n,t)=>{let e=document.createElement("canvas");return e.width=n,e.height=t,[e,e.getContext("2d")]};function pc(n,t=0,e=0){let i=new vs(n);return i.colorSpace=gn,i.anisotropy=8,t&&(i.wrapS=i.wrapT=rr,i.repeat.set(t,e)),i}function pp(n){return()=>(n=n*16807%2147483647)/2147483647}function cv(){let[t,e]=Go(256,256),i=pp(5);e.fillStyle="#1c7f52",e.fillRect(0,0,256,256);for(let s=0;s<9e3;s++)e.fillStyle=i()>.5?`rgba(255,255,255,${i()*.05})`:`rgba(0,30,14,${i()*.09})`,e.fillRect(i()*256,i()*256,1+i()*1.6,1);return t}function hv(){let[e,i]=Go(1024,128),s=pp(19);i.fillStyle="#6b3d1f",i.fillRect(0,0,1024,128);for(let r=0;r<260;r++){let o=s()*128,a=s()*.22;i.strokeStyle=s()>.45?`rgba(38,17,6,${a})`:`rgba(190,120,62,${a*.7})`,i.lineWidth=.6+s()*2.2,i.beginPath();for(let l=0;l<=1024;l+=64){let c=o+Math.sin(l/1024*Math.PI*2+r)*2.5;l?i.lineTo(l,c):i.moveTo(l,c)}i.stroke()}return e}function dp(n,t){let e=t/2,[i,s]=Go(t,e);if(s.fillStyle=n>8?"#f6f1e4":mc(n),s.fillRect(0,0,t,e),n>8&&(s.fillStyle=mc(n),s.fillRect(0,e*.2,t,e*.6)),n)for(let r of[.25,.75]){s.save(),s.translate(r*t,e/2),s.fillStyle="#f8f4ea",s.beginPath(),s.arc(0,0,e*.185,0,7),s.fill(),s.fillStyle="#15161a",s.font=`600 ${e*(n>9?.215:.26)}px Plex, system-ui, sans-serif`,s.textAlign="center",s.textBaseline="alphabetic";let o=s.measureText(String(n));s.fillText(String(n),0,(o.actualBoundingBoxAscent-o.actualBoundingBoxDescent)/2),(n===6||n===9)&&s.fillRect(-e*.06,e*.115,e*.12,e*.018),s.restore()}else{s.fillStyle="#c8452f";for(let[r,o]of[[.25,.5],[.75,.5],[0,.5],[1,.5],[.5,.5]])s.beginPath(),s.arc(r*t,o*e,e*.028,0,7),s.fill()}return i}function uv(){let n=1.27+Sr,t=.635+Sr,e=[.0645,.0625],i={},s=new Ki,r=.07;s.moveTo(-Je+r,-Ke),s.lineTo(Je-r,-Ke),s.quadraticCurveTo(Je,-Ke,Je,-Ke+r),s.lineTo(Je,Ke-r),s.quadraticCurveTo(Je,Ke,Je-r,Ke),s.lineTo(-Je+r,Ke),s.quadraticCurveTo(-Je,Ke,-Je,Ke-r),s.lineTo(-Je,-Ke+r),s.quadraticCurveTo(-Je,-Ke,-Je+r,-Ke);let o=new Ji,a=xn,l=(O,G,U,X)=>Math.atan2(X-O.y,U-O.x),c=(O,G,U,X)=>Math.sqrt(G*G-(U-(X?O.x:O.y))**2),h=(O,G,U,X,B,W)=>{o.lineTo(U,X),o.absarc(O.x,O.y,G,l(O,G,U,X),l(O,G,B,W),!1)},[d,u,f,_,b,m]=a,g=c(f,e[0],t),x=c(u,e[1],t),M=c(f,e[0],n,1);o.moveTo(b.x+x,-t),h(m,e[0],m.x-g,-t,n,m.y+M),h(f,e[0],n,f.y-M,f.x-g,t),h(u,e[1],x,t,-x,t),h(d,e[0],d.x+g,t,-n,d.y-M),h(_,e[0],-n,_.y+M,_.x+g,-t),h(b,e[1],-x,-t,x,-t),s.holes.push(o),i.frame=new uo(s,{depth:br+.05-.006,bevelEnabled:!0,bevelSize:.006,bevelThickness:.006,bevelSegments:3,curveSegments:20}).rotateX(-Math.PI/2).translate(0,-.05,0);{let O=i.frame.attributes.position,G=i.frame.attributes.uv;for(let U=0;U<O.count;U++){let X=O.getX(U),B=O.getZ(U);Math.abs(B)>t&&Math.abs(X)<n+(Math.abs(B)-t)?G.setXY(U,X/1.1,(B+O.getY(U))*5):G.setXY(U,B/1.1+.37,(X+O.getY(U))*5)}}let v=new Ki,R=Je-.012,w=Ke-.012;v.moveTo(-R,-w),v.lineTo(R,-w),v.lineTo(R,w),v.lineTo(-R,w),v.closePath(),a.forEach((O,G)=>{let U=new Ji;U.absarc(O.x,O.y,(G%3===1?e[1]:e[0])-.002,0,Math.PI*2,!0),v.holes.push(U)}),i.bed=new po(v,28).rotateX(-Math.PI/2);{let O=i.bed.attributes.position,G=i.bed.attributes.uv;for(let U=0;U<O.count;U++)G.setXY(U,O.getX(U)*3,O.getZ(U)*3)}let p=[],y=(...O)=>{let G=O.length===4?[0,1,2,0,2,3]:[0,1,2];for(let U of G)p.push(O[U].x,O[U].y,O[U].z)},E=Sr*.788/.6157,A=Sr*.2419/.9703,C=.1159/Math.SQRT2,F=.1286/2,H=br-.002,L=(O,G,U,X)=>{let B=Ae(...O,fp),W=Ae(...G,fp),j=Ae(...O,0),dt=Ae(...G,0),It=Ae(...U,H),Z=Ae(...X,H),vt=Ae(...U,0),Ut=Ae(...X,0);y(B,W,Z,It),y(j,dt,W,B),y(dt,Ut,Z,W),y(vt,j,B,It)};for(let O of[1,-1])for(let G of[1,-1]){let U=[G*F,O*.635],X=[G*(1.27-C),O*.635],B=[G*(F-A),O*t],W=[G*(1.27-C+E),O*t];G*O>0?L(U,X,B,W):L(X,U,W,B)}for(let O of[1,-1]){let G=.635-C,U=[O*1.27,G],X=[O*1.27,-G],B=[O*n,G+E],W=[O*n,-G-E];O>0?L(U,X,B,W):L(X,U,W,B)}return i.cush=new an,i.cush.setAttribute("position",new we(p,3)),i.cush.setAttribute("uv",new we(p.flatMap((O,G)=>G%3===0?[O*3]:G%3===2?[O*3]:[]),2)),i.cush.computeVertexNormals(),i}function Vo(n,t,e,i,s,r=0,o=4){let a=o,l=null,c=null;for(let f=0;f<16;f++)if(f!==r&&n[f]){let _=Li.touch(t-n[f][0],e-n[f][1],i,s,4*.028575*.028575,a);_>=0&&_<a&&(a=_,l=f)}for(let f of fc){let _=i*f.nx+s*f.ny;if(_>=0)continue;let b=t-f.ax,m=e-f.ay,g=b*f.nx+m*f.ny;if(g<0)continue;let x=Math.max(0,(g-.028575)/-_);if(x>=a)continue;let M=(b+i*x)*f.tx+(m+s*x)*f.ty;M<0||M>f.l||(a=x,l=null)}for(let f of zo){let _=Li.touch(t-f[0],e-f[1],i,s,.028575*.028575,a);_>=0&&_<a&&(a=_,l=null)}let h=null;for(let f=0;f<6;f++){let _=xn[f],b=Li.touch(t-_.x,e-_.y,i,s,_.r*_.r,a);b>=0&&b<a&&(a=b,l=null,h=f)}let d=t+i*a,u=e+s*a;return l!==null&&(c=[(n[l][0]-d)/(2*.028575),(n[l][1]-u)/(2*.028575)]),{x:d,y:u,t:a,hit:l,n:c,pocket:h}}function mp(n,{onAim:t,onAimEnd:e,onPlace:i,onPlaceEnd:s,onTap:r,onView:o,onEvent:a,onSound:l,onLevel:c,light:h=!1,levels:d,auto:u=!0}={}){let f=new nc({canvas:n,antialias:!0,powerPreference:"high-performance"});f.toneMapping=To,f.toneMappingExposure=.98,f.shadowMap.enabled=!0,f.shadowMap.autoUpdate=!1;let _=[2,1.5,1.25,1,.8],b=matchMedia("(pointer: coarse)").matches,m={top:h?1:0,low:h?2:b?1:0,...d},g=()=>Math.min(window.devicePixelRatio||1,_[P.top?m.top:m.low]),x=new Yi;x.background=new ge("#1d2a27");let M=new yr(f);x.environment=M.fromScene(new rc,.04).texture,x.environmentIntensity=.55,M.dispose();let v=new dn(24,1,.05,30),R=new So("#ffedcb",2.35);R.position.set(-1.2,3.4,1.5),R.castShadow=!0,R.shadow.mapSize.setScalar(2048),Object.assign(R.shadow.camera,{left:-1.7,right:1.7,top:1.2,bottom:-1.2,near:.5,far:6}),R.shadow.bias=-4e-4,R.shadow.normalBias=.002,R.shadow.radius=3,R.layers.enableAll(),x.add(R,R.target);let w=uv(),p=pc(cv(),1,1),y=N=>new oi({roughness:.95,metalness:0,...N}),E=(N,k,q=3)=>{let st=new Te(N,k);return st.receiveShadow=!!(q&1),st.castShadow=!!(q&2),st.layers.set(1),x.add(st),st},A=(N,k,q)=>new bs({map:N,color:k,emissive:new ge(...q)});E(w.bed,A(p,"#d6dcd6",av),1),E(w.cush,y({map:p,color:"#c4d6c8",side:vn})),E(w.frame,y({map:pc(hv(),1,1),roughness:.42}));let C=new Ti({color:"#070808"}),F=new oi({color:"#1a1512",roughness:.9,side:vn});xn.forEach((N,k)=>{let q=k%3===1?.0625:.0645;E(new io(q,q,.16,28,1,!0),F,0).position.copy(Ae(N.x,N.y,-.08)),E(new Ms(q,28).rotateX(-Math.PI/2),C,0).position.copy(Ae(N.x,N.y,-.085))});{let N=new Ms(.0078,18).rotateX(-Math.PI/2),k=[];for(let ht of[1,-1]){for(let ut of[1,2,3,5,6,7])k.push([-1.27+ut*.3175,ht*(.635+.0937)]);for(let ut of[1,2,3])k.push([ht*(1.27+.0937),-.635+ut*.3175])}let q=new ys(N,y({color:"#f1e6c8",roughness:.4}),k.length),st=new Qe;k.forEach((ht,ut)=>{st.position.copy(Ae(ht[0],ht[1],br+5e-4)),st.updateMatrix(),q.setMatrixAt(ut,st.matrix)}),q.layers.set(1),x.add(q)}let H=(N,k)=>new Ti({color:N,transparent:!0,opacity:k,depthWrite:!1,toneMapped:!1}),L=new Ai(1,1).rotateX(-Math.PI/2),O=new Te(L,H("#dff3e4",.28));O.scale.set(.0035,1,2*.635),O.position.copy(Ae(-.635,0,6e-4));let G=new Te(new Ms(.006,16).rotateX(-Math.PI/2),H("#dff3e4",.5));G.position.copy(Ae(.635,0,6e-4)),O.layers.set(1),G.layers.set(1),x.add(O,G);let U=new Te(L,H("#ffd772",.1));U.scale.set(1.27+-.635,1,2*.635),U.position.copy(Ae((-.635-1.27)/2,0,5e-4)),U.visible=!1,x.add(U);let X=E(new Ai(14,14).rotateX(-Math.PI/2),A(null,"#20302b",lv),0);X.position.y=-.62;let B=new Yn(.16,.56,.16),W=y({color:"#4d2a14",roughness:.5});for(let N of[-1,1])for(let k of[-.5,.5])E(B,W).position.copy(Ae(N,k,-.33));let j=E(new Yn(2*Je-.06,.12,2*Ke-.06),W,2);j.position.y=-.19;let dt=new mo(.028575,h?24:36,h?16:24),It=(()=>{let[N,k]=Go(64,64),q=k.createRadialGradient(32,32,4,32,32,31);return q.addColorStop(0,"rgba(0,14,6,.62)"),q.addColorStop(.55,"rgba(0,14,6,.34)"),q.addColorStop(1,"rgba(0,14,6,0)"),k.fillStyle=q,k.fillRect(0,0,64,64),new vs(N)})(),Z=[...Array(16)].map((N,k)=>{let q=new Te(dt,new go({map:pc(dp(k,512)),roughness:.13,metalness:0,clearcoat:h?0:.6,clearcoatRoughness:.08}));q.visible=!1;let st=new Te(L,new Ti({map:It,transparent:!0,depthWrite:!1,toneMapped:!1}));return st.scale.setScalar(.028575*2.9),st.renderOrder=1,x.add(q,st),q.userData={i:k,s:st,drop:null},q}),vt=new yn,Ut=()=>{let N=P.port||P.scenic?-Math.PI/2:0;return vt.setFromEuler(new kn(-Math.PI/2,0,0)).premultiply(new yn().setFromAxisAngle(new Y(0,1,0),N))};function Ft(N,k,q,st=.028575){let ht=Z[N],ut=ht.userData;ht.position.copy(Ae(k,q,st)),ht.visible=!0,ut.x=k,ut.y=q,ut.s.visible=st>.028575*.6&&st<.028575*3,ut.s.position.copy(Ae(k+.0055,q+.0065,.0012+N*1e-5))}let Ct=N=>{Z[N].visible=Z[N].userData.s.visible=!1,Z[N].userData.drop=null};function Wt(N,k){S&&Pt(),N.forEach((q,st)=>{if(q){let ht=Z[st].visible;Ft(st,q[0],q[1]),(!ht||k)&&Z[st].quaternion.copy(Ut())}else Ct(st)}),yt()}let ve=new Mi;{let N=[[0,0],[.0062,0],[.0065,.006],[.0065,.03],[.0105,.8],[.0145,1.42],[.0135,1.45],[0,1.45]].map(q=>new wt(...q)),k=(q,st,ht,ut)=>{let Nt=[];for(let re=0;re<=6;re++){let Ht=q+(st-q)*re/6,Ie=.0065;for(let ae=1;ae<N.length;ae++)Ht>=N[ae-1].y&&Ht<=N[ae].y&&N[ae].y>N[ae-1].y&&(Ie=N[ae-1].x+(N[ae].x-N[ae-1].x)*(Ht-N[ae-1].y)/(N[ae].y-N[ae-1].y));Nt.push(new wt(Math.max(Ie,.006),Ht))}let mt=new Te(new fo(Nt,18),y({color:ht,roughness:ut}));ve.add(mt)};k(0,.012,"#3d6fb0",.9),k(.012,.035,"#f4efe2",.4),k(.035,.82,"#dcb479",.35),k(.82,.86,"#f4efe2",.3),k(.86,1.42,"#5a1f16",.3),k(1.42,1.45,"#17181a",.6),ve.rotation.order="YXZ",ve.visible=!1,x.add(ve)}let Jt=(N,k,q)=>{let st=new Te(L,H(N,k));return st.userData.w=q,st.visible=!1,st.renderOrder=2,x.add(st),st},ce=Jt("#ffffff",.92,.0042),fe=Jt("#ffd772",.95,.0046),ct=Jt("#ffffff",.6,.0034),bt=new Te(new Ri(.028575*.86,.028575,40).rotateX(-Math.PI/2),H("#ffffff",.95));bt.visible=!1,bt.renderOrder=2;let _t=new Te(new Ri(.028575*1.5,.028575*1.85,48).rotateX(-Math.PI/2),H("#ffd772",.95));_t.visible=!1,_t.renderOrder=2,x.add(bt,_t);let Ot=new Te(new Ri(.066,.082,48).rotateX(-Math.PI/2),H("#ffd772",1)),At=new Te(new Ri(.028575*1.12,.028575*1.42,40).rotateX(-Math.PI/2),H("#ffd772",1)),he=xn.map(N=>{let k=new Te(new Ri(.066,.073,40).rotateX(-Math.PI/2),H("#ffd772",.4));return k.position.copy(Ae(N.x,N.y,br+.004)),k.visible=!1,x.add(k),k});for(let N of[Ot,At])N.visible=!1,N.renderOrder=4,x.add(N);At.material.depthTest=!1,Ot.material.depthTest=!1;let Gt=Jt("#ffffff",.8,.03);Gt.renderOrder=0;{let[N,k]=Go(128,32),q=k.createImageData(128,32);for(let st=0;st<32;st++)for(let ht=0;ht<128;ht++){let ut=Math.sin((st+.5)/32*Math.PI)**2*Math.min(1,ht/8,(127-ht)/8);q.data.set([0,22,10,ut*120],(st*128+ht)*4)}k.putImageData(q,0,0),Gt.material.map=new vs(N),Gt.material.color.set("#fff")}let de=(N,k,q,st,ht)=>{let ut=Math.hypot(st-k,ht-q);if(N.visible=ut>.004,!N.visible)return;let Nt=Math.min(2.4,Math.max(.8,1.15/tt*1e3/4));N.scale.set(ut,1,N.userData.w*Nt),N.position.copy(Ae((k+st)/2,(q+ht)/2,.0022)),N.rotation.y=Math.atan2(ht-q,st-k)},Xt=null,Kt=[1,0],z=0;function Ne(){let N=!Xt||!!S||!Z[0].visible;ve.visible=!N;for(let Ie of[ce,fe,ct,Gt,bt])Ie.visible=!1;if(N)return;let k=Z[0].userData,[q,st]=Kt,ht=Z.map(Ie=>Ie.visible?[Ie.userData.x,Ie.userData.y]:null),ut=.075,Nt=.028575+.012+z*.34,mt=-st*(Xt.a??0)*.028575*-1,re=q*(Xt.a??0)*.028575*-1;ve.position.copy(Ae(k.x-q*Nt+mt,k.y-st*Nt+re,.028575+(Xt.b??0)*.028575*.9+Nt*ut*.4)),ve.rotation.set(-Math.PI/2+ut,0,0),ve.rotation.y=Math.atan2(-q,st),ve.rotation.x=Math.PI/2-ut;{let Ie=-Nt*1,ae=1.45+Nt,ze=.01,Be=.013,Ye=ae;for(let[xe,He,on]of[[k.x,-q,1.27+Sr],[k.y,-st,.635+Sr]])Math.abs(He)>1e-4&&(Ye=Math.min(Ye,((He>0?on:-on)-xe)/He));de(Gt,k.x+q*Ie+ze,k.y+st*Ie+Be,k.x-q*Math.max(Nt,Ye)+ze,k.y-st*Math.max(Nt,Ye)+Be)}if(Xt.guide==="none")return de(ce,k.x+q*.028575*1.4,k.y+st*.028575*1.4,k.x+q*.16,k.y+st*.16);let Ht=Vo(ht,k.x,k.y,q,st);if(de(ce,k.x+q*.028575,k.y+st*.028575,Ht.x-q*(Ht.hit===null?0:.028575),Ht.y-st*(Ht.hit===null?0:.028575)),bt.visible=!0,bt.position.copy(Ae(Ht.x,Ht.y,.0024)),Ht.hit!==null){let[Ie,ae]=Ht.n,ze=ht[Ht.hit],Be=q*Ie+st*ae,Ye=.1+.05*Be;Xt.guide==="long"&&(ht[0]=null,Ye=Math.min(Ye>9?0:3,Vo(ht,ze[0],ze[1],Ie,ae,Ht.hit,3).t)*(Be<.12?.3:1)),de(fe,ze[0]+Ie*.028575,ze[1]+ae*.028575,ze[0]+Ie*Math.max(Ye,.028575),ze[1]+ae*Math.max(Ye,.028575));let xe=q-Be*Ie,He=st-Be*ae,on=Xt.guide==="long"?.26:.1;de(ct,Ht.x+xe*.028575*1.05,Ht.y+He*.028575*1.05,Ht.x+xe*on,Ht.y+He*on)}}let ee=null,Re=0;function Lt(N,k){let q=Xt,st=performance.now();Xt=N,ee=null,N&&(k||!q?(Kt=[N.x,N.y],z=N.p??0,N.at&&Z[0].visible&&Ft(0,...N.at)):ee={t:st,d:Math.min(300,Math.max(60,st-Re)),a:Math.atan2(Kt[1],Kt[0]),p:z,c:Z[0].visible?[Z[0].userData.x,Z[0].userData.y]:null},Re=st),Ne(),yt()}function Ce(){if(!Xt||!ee)return!1;let N=Math.min(1,(performance.now()-ee.t)/ee.d),k=Math.atan2(Xt.y,Xt.x)-ee.a;k>Math.PI&&(k-=2*Math.PI),k<-Math.PI&&(k+=2*Math.PI);let q=ee.a+k*N;return Kt=[Math.cos(q),Math.sin(q)],z=ee.p+((Xt.p??0)-ee.p)*N,Xt.at&&ee.c&&Z[0].visible&&Ft(0,ee.c[0]+(Xt.at[0]-ee.c[0])*N,ee.c[1]+(Xt.at[1]-ee.c[1])*N),N>=1&&(Kt=[Xt.x,Xt.y],ee=null),!0}let te=0,qt={pockets:!1,b:null,p:null,hand:!1,kitchen:!1};function I(N){qt={...qt,...N},Ot.visible=qt.p!==null,qt.p!==null&&Ot.position.copy(Ae(xn[qt.p].x,xn[qt.p].y,br+.006)),At.visible=qt.b!==null&&Z[qt.b]?.visible,At.visible&&At.position.copy(Ae(Z[qt.b].userData.x,Z[qt.b].userData.y,.06)),he.forEach((k,q)=>k.visible=qt.pockets&&q!==qt.p),U.visible=qt.kitchen&&qt.hand;{let k=_t.visible;_t.visible=qt.hand&&Z[0].visible,_t.visible&&!k&&(te=performance.now()+2600)}_t.visible&&_t.position.copy(Ae(Z[0].userData.x,Z[0].userData.y,.0023)),yt()}let S=null,$=null,pt=new yn,lt=new Y;function Tt(N,{onDone:k}={}){Pt(),Wt(N.from.map(ut=>ut&&[...ut])),Xt??(Xt={x:N.x,y:N.y,p:Math.min(1,N.v/8),guide:"none"}),Kt=[N.x,N.y];let q=Math.max(z,.12);$={sh:N,onDone:k,t0:performance.now()+110,ev:0,pre:q,hit:!1},I({hand:!1,pockets:!1}),yt();let st=$.t0,ht=new Li(N.from,N);for(;ht.moving;)ht.step();l?.(N.v,ht.ev,st)}function Pt(){S=null,$=null,Xt=null,Z.forEach((N,k)=>{N.userData.drop&&Ct(k)})}function ot(N,k){let q=(N-$.t0)/1e3;if(q<0){z=$.pre*Math.max(0,1+q/.11)**0*Math.max(0,-q/.11),Ne();return}$.hit||($.hit=!0,S=new Li($.sh.from,$.sh),z=0,Ne());let st=Math.floor(q/Is),ht=performance.now()+24;for(;S.moving&&S.steps<st&&(S.step(),!(performance.now()>ht&&st-S.steps<400)););let ut=Math.max(0,Math.min(1,q/Is-S.steps))*Is;for(;$.ev<S.ev.length;$.ev++){let Nt=S.ev[$.ev];a?.(Nt),Nt.k==="pot"&&(Z[Nt.b].userData.drop={t:N,x:Nt.x,y:Nt.y,vx:Nt.vx,vy:Nt.vy,p:Nt.p})}for(let Nt of S.b)Nt.on&&(Ft(Nt.i,Nt.x+Nt.vx*ut,Nt.y+Nt.vy*ut),at(Nt.i,Nt.wx,Nt.wy,Nt.wz,k));if(!S.moving&&!Z.some(Nt=>Nt.userData.drop)){let Nt=$.onDone;$=null,S=null,Xt=null,Nt?.()}}function at(N,k,q,st,ht){let ut=Math.sqrt(k*k+q*q+st*st);ut<.001||(lt.set(k/ut,st/ut,-q/ut),Z[N].quaternion.premultiply(pt.setFromAxisAngle(lt,ut*ht/1e3)).normalize())}function Et(N,k){let q=!1;return Z.forEach((st,ht)=>{let ut=st.userData.drop;if(!ut)return;let Nt=(N-ut.t)/1e3;if(Nt>.34)return Ct(ht);q=!0;let mt=xn[ut.p],re=ut.x+ut.vx*Nt,Ht=ut.y+ut.vy*Nt,Ie=re-mt.x,ae=Ht-mt.y,ze=Math.hypot(Ie,ae),Be=.064-.028575;ze>Be&&Nt>.02&&(re=mt.x+Ie/ze*Be,Ht=mt.y+ae/ze*Be),Ft(ht,re,Ht,.028575-4.9*Nt*Nt*.5-Nt*.05),st.userData.s.visible=!1,at(ht,-ut.vy/.028575*.6,ut.vx/.028575*.6,0,k)}),q}let P={scenic:!1,port:!0,top:!0,zoom:1,px:0,py:0,el:.42,inset:{t:60,b:130,l:8,r:8}},tt=300,nt=1,Mt=1,St=1,ft=null,$t=()=>P.scenic?!1:P.top?P.zoom!==1:Math.abs(P.el-.42)>.02||P.zoom!==1;function se(N=1){nt=n.clientWidth||1,Mt=n.clientHeight||1;let k=P.inset,q=Math.max(60,nt-k.l-k.r),st=Math.max(60,Mt-k.t-k.b),ht=k.l+q/2,ut=k.t+st/2;P.port=st>q,v.aspect=nt/Mt;let Nt=Math.tan((v.fov=P.top?20:34)*Math.PI/360),mt=new Y,re=new Y,Ht=new Y,Ie=P.port?[2*Ke,2*Je]:[2*Je,2*Ke];if(tt=Math.min(q/Ie[0],st/Ie[1])*P.zoom,P.top){let ae=Mt/(2*tt*Nt),ze=Math.max(0,Je-(P.port?st:q)/2/tt),Be=Math.max(0,Ke-(P.port?q:st)/2/tt);P.px=Math.max(-ze,Math.min(ze,P.px)),P.py=Math.max(-Be,Math.min(Be,P.py)),Ht.copy(Ae(P.px,P.py,br)),mt.copy(Ht),mt.y+=ae,re.copy(P.port?Ae(1,0):Ae(0,1))}else if(P.scenic){let ae=P.port?1:.86;Ht.copy(Ae(.7,0,.03)),mt.copy(Ae(.7-1.02*ae,-.42*ae,.5*ae)),re.set(0,1,0)}else{let ae=Z[0].visible?Z[0].userData:{x:-.635,y:0},[ze,Be]=zt,Ye=(P.port?1.5:1.15)/P.zoom,xe=P.port?.5:.42;Ht.copy(Ae(ae.x+ze*xe,ae.y+Be*xe,.02)),mt.copy(Ht).add(Ae(-ze*(Ye*Math.cos(P.el)+.12),-Be*(Ye*Math.cos(P.el)+.12),Ye*Math.sin(P.el)+.1)),re.set(0,1,0)}ft&&N<1&&(mt.lerpVectors(ft.P,mt,N),Ht.lerpVectors(ft.T,Ht,N),re.lerpVectors(ft.U,re,N).normalize(),v.fov=ft.f+(v.fov-ft.f)*N),v.up.copy(re),v.position.copy(mt),v.lookAt(Ht),v.userData={P:mt,T:Ht,U:re,f:v.fov},v.setViewOffset(nt,Mt,nt/2-ht,Mt/2-ut,nt,Mt),v.updateProjectionMatrix(),v.updateMatrixWorld()}let xt=!0,zt=[1,0];function ue(){xt||(ft={...v.userData,P:v.position.clone(),U:v.up.clone(),T:v.userData.T.clone(),f:v.fov},St=performance.now(),yt())}let Dt=()=>o?.({off:$t(),top:P.top});function Se(N,k=!1){P.top===N&&P.scenic===k||(P.top=N,P.scenic=k,P.zoom=1,P.px=P.py=0,P.el=.42,zt=[...Kt],ue(),ie(),Dt())}function Pe(){P.zoom=1,P.px=P.py=0,P.el=.42,ue(),Dt()}function bn(N,k,q){let st=P.top&&gt(k,q);if(P.zoom=Math.min(3,Math.max(1,N)),P.zoom<1.03&&(P.zoom=1),se(),st){let ht=gt(k,q);ht&&(P.px+=st.x-ht.x,P.py+=st.y-ht.y,se())}yt(),Dt()}let cs=new bo,D=new En(new Y(0,1,0),-.028575),J=new wt,rt=new Y;function gt(N,k){let q=n.getBoundingClientRect();return J.set((N-q.left)/q.width*2-1,1-(k-q.top)/q.height*2),cs.setFromCamera(J,v),cs.ray.intersectPlane(D,rt)?{x:rt.x,y:-rt.z}:null}let Qt=(N,k,q=.028575)=>{let st=Ae(N,k,q).project(v);return[(st.x+1)/2*nt,(1-st.y)/2*Mt]},ne=new Map,Yt=null,Oe=null,$e={aim:!1,hand:!1};n.addEventListener("pointerdown",N=>{if(n.setPointerCapture?.(N.pointerId),ne.set(N.pointerId,[N.clientX,N.clientY]),ne.size>1){Yt?.k==="hand"&&s?.(),Yt=null;let[ut,Nt]=[...ne.values()];Oe={d:Math.hypot(ut[0]-Nt[0],ut[1]-Nt[1]),z:P.zoom,m:[(ut[0]+Nt[0])/2,(ut[1]+Nt[1])/2]};return}let k=gt(N.clientX,N.clientY),q=Z[0].userData,st=N.pointerType==="touch",ht=$e.aim?"aim":"pan";if($e.hand&&k&&Z[0].visible){let ut=Qt(q.x,q.y);Math.hypot(ut[0]-N.clientX,ut[1]-N.clientY)<(st?38:26)&&(ht="hand")}Yt={k:ht,x:N.clientX,y:N.clientY,lx:N.clientX,ly:N.clientY,f:k,moved:!1,touch:st,off:k&&ht==="hand"?[q.x-k.x,q.y-k.y]:null,el:P.el}}),n.addEventListener("pointermove",N=>{if(!ne.has(N.pointerId))return;if(ne.set(N.pointerId,[N.clientX,N.clientY]),Oe&&ne.size===2){let[q,st]=[...ne.values()],ht=Math.hypot(q[0]-st[0],q[1]-st[1]),ut=[(q[0]+st[0])/2,(q[1]+st[1])/2],Nt=P.top&&gt(...Oe.m),mt=Nt&&gt(...ut);if(Nt&&mt){let re=Nt.x-mt.x,Ht=Nt.y-mt.y;P.px+=re,P.py+=Ht}Oe.m=ut,bn(Oe.z*ht/Oe.d,...ut);return}if(!Yt)return;if(!Yt.moved){if(Math.hypot(N.clientX-Yt.x,N.clientY-Yt.y)<(Yt.touch?7:3))return;Yt.moved=!0,Yt.lx=N.clientX,Yt.ly=N.clientY,Yt.f=gt(N.clientX,N.clientY);return}if(Yt.k==="aim"&&!P.top){let q=(N.clientX-Yt.lx)*.0042,st=Math.cos(q),ht=Math.sin(-q);t?.(Kt[0]*st-Kt[1]*ht,Kt[0]*ht+Kt[1]*st),P.el=Math.min(1.25,Math.max(.16,P.el+(N.clientY-Yt.ly)*.004)),Yt.lx=N.clientX,Yt.ly=N.clientY,Dt(),yt();return}let k=gt(N.clientX,N.clientY);if(k){if(Yt.k==="hand"){i?.(k.x+Yt.off[0],k.y+Yt.off[1]);return}if(Yt.k==="aim"&&Yt.f){let q=Z[0].userData,st=Yt.f.x-q.x,ht=Yt.f.y-q.y,ut=k.x-q.x,Nt=k.y-q.y,mt=Math.max(.3*.3,Math.hypot(st,ht)*Math.hypot(ut,Nt)),re=Math.max(-.6,Math.min(.6,(st*Nt-ht*ut)/mt)),Ht=Math.sqrt(1-re*re);Yt.f={...k},t?.(Kt[0]*Ht-Kt[1]*re,Kt[0]*re+Kt[1]*Ht);return}if(Yt.k==="pan"&&P.top&&P.zoom>1&&Yt.f){let q=gt(Yt.lx,Yt.ly);P.px+=q.x-k.x,P.py+=q.y-k.y,Yt.lx=N.clientX,Yt.ly=N.clientY,se(),yt()}else if(Yt.k==="pan"&&!P.top){let q=(N.clientX-Yt.lx)*.005,st=Math.cos(q),ht=Math.sin(-q);zt=[zt[0]*st-zt[1]*ht,zt[0]*ht+zt[1]*st],P.el=Math.min(1.25,Math.max(.16,P.el+(N.clientY-Yt.ly)*.004)),Yt.lx=N.clientX,Yt.ly=N.clientY,Yt.own=!0,Dt(),yt()}}});let hs=N=>{let k=Yt;if(ne.delete(N.pointerId),ne.size<2&&(Oe=null),Yt=null,!k)return;if(k.k==="hand"&&k.moved)return s?.();if(k.moved){k.k==="aim"&&e?.();return}if(N.type!=="pointerup")return;let q=gt(N.clientX,N.clientY);if(!q)return;let st=null,ht=.06,ut=null,Nt=Math.max(.05,20/tt);for(let mt=1;mt<16;mt++)if(Z[mt].visible){let re=Math.hypot(Z[mt].userData.x-q.x,Z[mt].userData.y-q.y);re<ht&&(ht=re,st=mt)}xn.forEach((mt,re)=>{Math.hypot(mt.x-q.x,mt.y-q.y)<.075+Nt*.6&&(ut=re)}),st!==null&&ht<.028575&&(ut=null),r?.({ball:ut===null?st:null,pocket:ut,x:q.x,y:q.y})};n.addEventListener("pointerup",hs),n.addEventListener("pointercancel",hs),n.addEventListener("wheel",N=>{N.preventDefault(),bn(P.zoom*Math.exp(-N.deltaY*.0014),N.clientX,N.clientY)},{passive:!1});let Un=x.background,Oi=new Yi,Uc=new ws(-1,1,1,-1,0,1),Cr=new zn({uniforms:{t:{value:null}},depthTest:!1,depthWrite:!1,toneMapped:!1,vertexShader:"varying vec2 u;void main(){u=uv;gl_Position=vec4(position.xy,0.,1.);}",fragmentShader:"uniform sampler2D t;varying vec2 u;void main(){gl_FragColor=vec4(texture2D(t,u).rgb,1.);}"});{let N=new Te(new Ai(2,2),Cr);N.frustumCulled=!1,Oi.add(N)}let jo=new Ti({colorWrite:!1,side:vn}),Fn=null,Hs="",ta="";function us(){let N=v.matrixWorld.elements.join()+v.projectionMatrix.elements.join()+f.domElement.width+"x"+f.domElement.height,k=N===ta;if(ta=N,!k&&Hs!==N)return x.background=Un,v.layers.enableAll(),f.autoClear=!0,f.render(x,v),"all";if(Hs!==N){let q=f.domElement.width,st=f.domElement.height;(Fn?.image.width!==q||Fn?.image.height!==st)&&(Fn?.dispose(),Fn=new jr(q,st),Fn.minFilter=Fn.magFilter=qe,Fn.generateMipmaps=!1,Cr.uniforms.t.value=Fn),x.background=Un,v.layers.set(1),f.autoClear=!0,f.render(x,v),f.copyFramebufferToTexture(Fn),Hs=N}else f.autoClear=!0,f.render(Oi,Uc);return x.background=null,f.autoClear=!1,P.top||(f.clearDepth(),x.overrideMaterial=jo,v.layers.set(1),f.render(x,v),x.overrideMaterial=null),v.layers.set(0),f.render(x,v),v.layers.enableAll(),f.autoClear=!0,"fast"}let T=()=>{Hs="",f.shadowMap.needsUpdate=!0},V=!1,it=0,K=!1,Q=[];function yt(){!V&&!xt&&(V=!0,requestAnimationFrame(Vt))}function Vt(){V=!1;let N=performance.now(),k=Math.min(200,N-it),q=!1;if($&&(ot(N,Math.min(k,60)),q=!0),Et(N,k)&&(q=!0),!$&&Xt&&Ce(k)&&(q=!0,Ne()),_t.visible&&N<te){let ut=1+Math.sin(N/240)*.07;_t.scale.set(ut,1,ut),q=!0}let st=1,ht=!!ft;if(ft&&(st=Math.min(1,(N-St)/650),st=1-(1-st)**3,st>=1?ft=null:q=!0),!P.top&&Xt&&!$){let ut=Math.min(1,k/70),Nt=zt[0]+(Kt[0]-zt[0])*ut,mt=zt[1]+(Kt[1]-zt[1])*ut,re=Math.hypot(Nt,mt)||1;Math.abs(Nt/re-Kt[0])+Math.abs(mt/re-Kt[1])>.001&&(q=!0),zt=[Nt/re,mt/re]}(q||!P.top||ht)&&se(st),us(),q&&K?Bt(N-it):Q=[],it=N,K=q,q&&yt()}let Rt={top:null,low:null};function Bt(N){let k=P.top?"top":"low";if(!u||Rt[k]==="stop"||N>250||document.hidden){Q=[];return}if(Q.push(N),Q.length<16)return;let q=Q.sort((ht,ut)=>ht-ut)[8];Q=[];let st=Rt[k];if(st&&(Rt[k]=null,q>st.mid*.88))return Rt[k]="stop",m[k]=st.level,c?.({...m}),ie();q>25&&m[k]<_.length-1&&(Rt[k]={mid:q,level:m[k]},m[k]=Math.min(_.length-1,m[k]+(q>50?2:1)),c?.({...m}),ie())}let Zt="";function ie(){let N=n.clientWidth,k=n.clientHeight;if(!N||!k)return;let q=g();(f.getPixelRatio()!==q||Zt!==N+"x"+k)&&(Zt=N+"x"+k,f.setPixelRatio(q),f.setSize(N,k,!1),T());let st=P.port;se(),st!==P.port&&!$&&Z.forEach(ht=>{ht.visible&&ht.userData.still!==!1&&ht.quaternion.copy(Ut())}),yt()}return addEventListener("resize",ie),n.addEventListener("webglcontextrestored",()=>{Fn=null,T(),yt()}),document.fonts?.load?.("600 40px Plex").then(()=>{Z.forEach((N,k)=>{N.material.map.dispose(),N.material.map=pc(dp(k,512)),N.material.needsUpdate=!0}),yt()}),{place:Wt,setAim:Lt,setMark:I,play:Tt,stop:Pt,setTop:Se,resetView:Pe,screenOf:Qt,floorAt:gt,view:P,cam:v,gl:f,scene:x,resize:ie,get level(){return{...m}},draw:us,repaint:T,get dir(){return Kt},get busy(){return!!$},get idle(){return!$&&!ft&&!Z.some(N=>N.userData.drop)},get ppm(){return tt},moveCue(N,k){Ft(0,N,k),_t.visible&&_t.position.copy(Ae(N,k,.0023)),Ne(),yt()},setCan(N){$e={...$e,...N}},at:N=>Z[N].visible?[Z[N].userData.x,Z[N].userData.y]:null,setInset(N){let k=JSON.stringify(N);k!==P.ik&&(P.ik=k,Object.assign(P.inset,N),ie())},start(){xt=!1,ie(),T(),yt()},render(){se(),T(),us(),us()},rect(){let N=P.inset,k=Math.max(60,nt-N.l-N.r),q=Math.max(60,Mt-N.t-N.b),st=q>k,ht=st?[2*Ke,2*Je]:[2*Je,2*Ke],ut=Math.min(k/ht[0],q/ht[1]);return{x:N.l+(k-ht[0]*ut)/2,y:N.t+(q-ht[1]*ut)/2,w:ht[0]*ut,h:ht[1]*ut,s:ut,port:st,rail:gu*ut}},finish(){if(!$)return;let N=$.onDone;$=null,S=null,Xt=null,N?.()},wake:yt}}var wu={};Op(wu,{FOOT:()=>Ds,HEAD:()=>In,HL:()=>Sn,HW:()=>Pn,OPTIONS:()=>wr,R:()=>me,SEATS:()=>yc,behind:()=>Ni,choose:()=>_u,decide:()=>Su,expire:()=>bu,foe:()=>is,foulText:()=>bc,freeSpot:()=>Ls,fresh:()=>qo,inHand:()=>Kn,inside:()=>mu,judge:()=>gp,kindOf:()=>Di,left:()=>Mc,merge:()=>vu,nearest:()=>Ho,needCall:()=>Sc,newRack:()=>Wo,newerPerm:()=>Tc,nextGame:()=>Mu,onEight:()=>Us,open:()=>Xo,outcome:()=>Yo,permOk:()=>xu,rack:()=>vc,settle:()=>Rc,stamp:()=>yu,strike:()=>Ac,tally:()=>Ec,timeFoul:()=>_p,turnSeat:()=>ss,turnTeam:()=>yp,valid:()=>wc});var yc={1:["a1","b1"],2:["a1","b1","a2","b2"]},Di=n=>n===8?"e":n<8?"s":"t",is=n=>n==="a"?"b":"a";function vc(n){let t=n%2147483646+1,e=u=>(t=t*48271%2147483647)%u,i=()=>(e(2001)-1e3)/1e7,s=hp(3e-4).map(([u,f])=>[u+i(),f+i()]),r=Array(16).fill(null),o=u=>{for(let f=u.length-1;f>0;f--){let _=e(f+1);[u[f],u[_]]=[u[_],u[f]]}return u},a=o([1,2,3,4,5,6,7]),l=o([9,10,11,12,13,14,15]),c=e(2),h=Array(15);h[4]=8,h[10]=c?a.pop():l.pop(),h[14]=c?l.pop():a.pop();let d=o([...a,...l]);for(let u=0;u<15;u++)h[u]??(h[u]=d.pop()),r[h[u]]=s[u];return r[0]=[...pu],r}var Wo=(n,t)=>({b:vc(n),t,i:{a:0,b:0},ph:"break",grp:{a:null,b:null},pk:null,pots:[],win:null,why:null,br:t}),Mc=(n,t)=>{let e=n.grp[t],i=0;if(e)for(let s=1;s<16;s++)Di(s)===e&&n.b[s]&&i++;return i},Xo=n=>!n.grp.a,Us=(n,t)=>!!n.grp[t]&&Mc(n,t)===0,Kn=n=>n.ph==="break"||n.ph==="hand"||n.ph==="kitchen",Ni=n=>n.ph==="break"||n.ph==="kitchen",Sc=(n,t)=>n.ph==="break"||n.ph==="pick"||n.ph==="over"?null:Us(n,n.t)?"eight":t==="std"?"both":null,fv={scratch:"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062F\u062E\u0644\u062A \u0627\u0644\u062C\u064A\u0628",none:"\u0645\u0627 \u0644\u0645\u0633 \u0623\u064A \u0643\u0631\u0629",wrong:"\u0644\u0645\u0633 \u0623\u0648\u0644 \u0634\u064A \u0643\u0631\u0629 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",eight:"\u0644\u0645\u0633 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0634\u064A",rail:"\u0645\u0627 \u0648\u0635\u0644\u062A \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629",off:"\u0637\u0644\u0639\u062A \u0643\u0631\u0629 \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",line:"\u0636\u0631\u0628 \u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637 \u0642\u0628\u0644 \u0645\u0627 \u062A\u0639\u062F\u0651\u064A\u0647 \u0627\u0644\u0628\u064A\u0636\u0627\u0621",time:"\u0627\u0646\u062A\u0647\u0649 \u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629"},bc=n=>fv[n]??"";function gp(n,t,e,i){let s=n.t,r=is(s),o={...n,b:t.b.map(w=>w&&[...w]),i:{...n.i},grp:{...n.grp},pk:null,pots:[...n.pots]},a=t.pots.filter(w=>w[0]!==0),l=t.pots.some(w=>w[0]===0)||t.off.includes(0),c=t.off.filter(w=>w),h=a.find(w=>w[0]===8),d=c.includes(8),u=w=>(o.t=r,o.i[s]^=1,o.ph=w,o),f=()=>(o.ph="play",o),_=(w,p)=>(o.ph="over",o.win=w,o.why=p,o),b=w=>{for(let p of a)(p[0]!==8||w)&&o.pots.push(p[0])},m=null,g=null,x=(w,p={})=>({g:w,foul:m,say:g,pots:a.map(y=>y[0]),...p}),M=Us(n,s),v=Xo(n);if(t.first===null)m="none";else if(n.ph!=="break"){let w=Di(t.first);(v?w==="e":M?w!=="e":w!==n.grp[s])?m=w==="e"?"eight":"wrong":Ni(n)&&!t.ok?m="line":!t.rail&&!a.length&&(m="rail")}if(l&&(m="scratch"),c.length&&(m="off"),n.ph==="break"){if(h||d){for(let p of a)p[0]!==8&&o.pots.push(p[0]);return o.b[8]=null,o.ph="pick",o.pk={k:m?"eightFoul":"eight",by:m?r:s,from:s},m&&(o.t=r,o.i[s]^=1,o.b[0]=null),g=m?"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629 \u0645\u0639 \u062E\u0637\u0623":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u0643\u0633\u0631\u0629",x(o)}b();let w=a.length||t.railed>=4;return m&&w?(g="\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u0627\u0644\u064A\u062F \u0648\u0631\u0627 \u0627\u0644\u062E\u0637",x(u("kitchen"))):w?a.length?(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(f())):(g="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629",x(u("play"))):(u("pick"),o.pk={k:m?"badFoul":"bad",by:r,from:s},g="\u0643\u0633\u0631\u0629 \u0646\u0627\u0642\u0635\u0629: \u0644\u0627\u0632\u0645 \u0664 \u0643\u0631\u0627\u062A \u062A\u0644\u0645\u0633 \u0627\u0644\u062D\u0627\u0641\u0629",x(o))}if(d)return b(),x(_(r,"off8"));if(h)return b(!0),M?m?x(_(r,"foul8")):i&&i.p!==h[1]?x(_(r,"pocket")):x(_(s,"win")):x(_(r,"early"));if(b(),m)return x(u("hand"));let R=e==="std"&&!M?a.filter(w=>i&&w[0]===i.b&&w[1]===i.p):a;if(v&&R.length){let w=Di(R[0][0]);return o.grp[s]=w,o.grp[r]=w==="s"?"t":"s",x(f(),{took:w})}return!M&&R.some(w=>Di(w[0])===n.grp[s])?x(f()):(a.length&&e==="std"&&!M&&!R.length&&(g="\u062F\u062E\u0644\u062A \u0643\u0631\u0629 \u063A\u064A\u0631 \u0627\u0644\u0644\u064A \u062D\u062F\u062F\u0647\u0627"),x(u("play")))}function _p(n){let t=is(n.t),e={...n,i:{...n.i,[n.t]:n.i[n.t]^1},t,pk:null};return n.ph==="break"?{...e,ph:"break",br:t}:n.ph==="pick"?_u(n,wr[n.pk.k][0][0],1):{...e,ph:Ni(n)?"kitchen":"hand"}}var wr={bad:[["go","\u0623\u0643\u0645\u0644 \u0639\u0644\u0649 \u0627\u0644\u0648\u0636\u0639"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],badFoul:[["hand","\u0622\u062E\u0630 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631 \u0623\u0646\u0627"]],eight:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0623\u0643\u0645\u0644"],["rerack","\u0623\u0639\u062F \u0627\u0644\u062A\u0631\u062A\u064A\u0628 \u0648\u0623\u0643\u0633\u0631"]],eightFoul:[["spot","\u0631\u062C\u0651\u0639 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0648\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u064A"],["rerack","\u064A\u0639\u064A\u062F \u062E\u0635\u0645\u064A \u0627\u0644\u0643\u0633\u0631\u0629"]]};function _u(n,t,e){if(n.ph!=="pick"||!wr[n.pk.k].some(a=>a[0]===t))return null;let{k:i,by:s,from:r}=n.pk;if(t==="rerack")return{...Wo(e,i==="eightFoul"?r:s),i:n.i};let o={...n,b:n.b.map(a=>a&&[...a]),pk:null,t:s};return t==="spot"?(o.b[8]=null,o.b[8]=up(o.b,8),o.ph=i==="eightFoul"?"kitchen":"play"):o.ph=t==="hand"?"kitchen":"play",o}var qo=(n={})=>{let t=n.n??1,e=n.br??"a",i=n.seed??1;return{n:t,mode:1,rule:"free",clock:0,aim:"long",h:null,seats:{a1:null,b1:null,a2:null,b2:null},on:!1,sv:0,q:0,e:null,re:{a:0,b:0},sc:[0,0],pm:{v:0,open:!1,mute:[],ok:[]},sh:null,...n,br:void 0,g:Wo(i,e),seed:i}},Ns=Number.isFinite,_c=Number.isInteger,dv=n=>n===null||typeof n?.id=="string"&&n.id.length<24&&typeof n.nm=="string"&&n.nm.length<24,xp=n=>Array.isArray(n)&&n.length===16&&n.every(t=>t===null||Array.isArray(t)&&Ns(t[0])&&Ns(t[1])&&Math.abs(t[0])<1.5&&Math.abs(t[1])<.85),pv=n=>n===null||n&&xp(n.from)&&Ns(n.x)&&Ns(n.y)&&Ns(n.v)&&n.v>0&&n.v<12&&Ns(n.a)&&Ns(n.b)&&Math.abs(n.a)<=1&&Math.abs(n.b)<=1,xu=n=>!!n&&_c(n.v)&&n.v>=0&&typeof n.open=="boolean"&&[n.mute,n.ok].every(t=>Array.isArray(t)&&t.length<80&&t.every(e=>typeof e=="string"&&e.length<24));function wc(n){return!!n&&_c(n.n)&&n.n>0&&_c(n.q)&&n.q>=0&&(n.mode===1||n.mode===2)&&["free","std"].includes(n.rule)&&[0,30,60].includes(n.clock)&&["long","short","none"].includes(n.aim)&&_c(n.sv)&&n.seats&&["a1","a2","b1","b2"].every(t=>dv(n.seats[t]))&&n.g&&xp(n.g.b)&&["a","b"].includes(n.g.t)&&["break","play","hand","kitchen","pick","over"].includes(n.g.ph)&&n.g.grp&&n.g.i&&Array.isArray(n.g.pots)&&(n.g.ph!=="pick"||!!wr[n.g.pk?.k])&&pv(n.sh)&&Array.isArray(n.sc)&&n.sc.length===2&&n.re&&xu(n.pm)}var yu=n=>[n.n,n.sv,n.q,n.e?1:0,n.re.a,n.re.b,n.pm.v].join("."),xc=(n,t)=>JSON.stringify(t)<JSON.stringify(n)?t:n,Tc=(n,t)=>xu(t)?t.v>n.v?t:t.v<n.v?n:xc(n,t):n,gc=n=>n.sh?1:0;function vu(n,t){if(!wc(t))return n;let e=o=>({seats:o.seats,sv:o.sv,on:o.on,mode:o.mode,rule:o.rule,clock:o.clock,aim:o.aim,h:o.h}),i={...t.sv>n.sv?e(t):t.sv<n.sv?e(n):xc(e(n),e(t)),pm:Tc(n.pm,t.pm)};if(t.n!==n.n)return{...t.n>n.n?t:n,...i};let s=o=>({q:o.q,g:o.g,sh:o.sh,seed:o.seed});return{...t.q>n.q?t:t.q<n.q?n:gc(n)!==gc(t)?gc(n)>gc(t)?n:t:xc(s(n),s(t)).g===n.g?n:t,...i,e:n.e&&t.e?xc(n.e,t.e):n.e??t.e,re:{a:n.re.a|t.re.a,b:n.re.b|t.re.b}}}var yp=n=>n.g.ph==="pick"?n.g.pk.by:n.g.t,ss=n=>{let t=yp(n);return t+(n.mode===2?n.g.i[t]+1:1)};function Yo(n){return n.e?{win:is(n.e.by),why:"resign"}:n.g.ph==="over"?{win:n.g.win,why:n.g.why}:null}var Ec=n=>{let t=Yo(n),e=[...n.sc];return t&&e[t.win==="a"?0:1]++,e},Mu=n=>qo({n:n.n+1,mode:n.mode,rule:n.rule,clock:n.clock,aim:n.aim,h:n.h,seats:n.seats,sv:n.sv,on:n.on,sc:Ec(n),pm:n.pm,seed:(n.seed*48271+11)%2147483647,br:n.n%2?"b":"a"});function Ac(n,t,e){let i=n.g;if(!t||i.ph==="pick"||i.ph==="over")return null;let s=i.b.map(a=>a&&[...a]);if(Kn(i)){let a=t.at??s[0]??[...pu];if(s[0]=null,!mu(a[0],a[1],Ni(i))||!Ls(s,a[0],a[1]))return null;s[0]=[a[0],a[1]]}if(!s[0])return null;let r=Math.sqrt(t.x*t.x+t.y*t.y);if(!(r>0)||!(t.v>0))return null;let o={from:s,x:t.x/r,y:t.y/r,v:t.v,a:t.a??0,b:t.b??0,call:t.call??null};return{sh:o,...Rc({...n,g:i},o)}}function Rc(n,t,e){let i=e??dc(t.from,t),s=gp({...n.g,b:t.from},i,n.rule,t.call);return{r:i,j:s,S:{...n,q:n.q+1,g:s.g,sh:{...t,r:i,foul:s.foul,say:s.say,took:s.took??null,by:n.g.t,ph:n.g.ph}}}}var Su=(n,t,e)=>{let i=_u(n.g,t,e);return i&&{...n,q:n.q+1,g:i,sh:null,seed:e}},bu=(n,t)=>n.g.ph==="over"?null:{...n,q:n.q+1,g:_p(n.g),sh:null,tf:n.q+1};var Fe,Bs,hi,Os=[],Pc=0,Tu=!1,Ui=()=>{try{if(!Fe||Fe.state==="closed"){Fe=new(window.AudioContext||window.webkitAudioContext)({latencyHint:"interactive"});let n=Fe.createDynamicsCompressor();n.threshold.value=-9,n.knee.value=6,n.ratio.value=12,n.attack.value=.002,n.release.value=.1,Bs=Fe.createGain(),Bs.gain.value=Tu?.4:.9,Bs.connect(n).connect(Fe.destination)}return Fe.state!=="running"&&Fe.resume().catch(()=>{}),!0}catch{return!1}};function Fs(n,t,e,i,s="sine",r=n){let o=Fe.createOscillator(),a=Fe.createGain();o.type=s,o.frequency.setValueAtTime(n,t),o.frequency.exponentialRampToValueAtTime(r,t+e),a.gain.setValueAtTime(1e-4,t),a.gain.exponentialRampToValueAtTime(i,t+.006),a.gain.exponentialRampToValueAtTime(1e-4,t+e),o.connect(a).connect(Bs),o.start(t),o.stop(t+e)}function Eu(){let n=77,t=()=>(n=n*16807%2147483647)/10737418235e-1-1,e=(a,l)=>{let c=Math.round(a*44100),h=Fe.createBuffer(1,c,44100),d=h.getChannelData(0);l(d,c);let u=0;for(let f of d)u=Math.max(u,Math.abs(f));for(let f=0;f<c;f++)d[f]*=Math.min(1,(c-f)/200)/u;return h},i=(a,l,c,h)=>{let d=Math.round(l*44100),u=Math.max(6,Math.round(c*44100));for(let f=0;f<u&&d+f<a.length;f++){let _=f/u;a[d+f]+=h*Math.sin(2*Math.PI*_)*Math.sin(Math.PI*_)}},s=(a,l,c,h,d)=>{let u=Math.round(l*44100);for(let f=0;u+f<a.length;f++){let _=f/44100;a[u+f]+=d*Math.sin(2*Math.PI*c*_)*Math.exp(-_/h)*Math.min(1,f/8)}},r=(a,l,c,h,d)=>{let u=Math.round(l*44100),f=1-Math.exp(-2*Math.PI*c/44100),_=0,b=0;for(let m=0;u+m<a.length;m++)_+=f*(t()-_),b+=f*.25*(_-b),a[u+m]+=d*3*(_-b)*Math.exp(-m/44100/h)},o=(a,l)=>e(.06,c=>{i(c,2e-4,a,1),i(c,.0019,a*1.2,-.34),i(c,.0034,a*1.3,.22),i(c,.0058,a*1.4,-.13),s(c,3e-4,l?1450:1900,.0045,.2),s(c,3e-4,l?2300:3150,.0028,.16),r(c,4e-4,l?2200:4200,.0065,.1)});return{hard:[o(34e-5),o(38e-5),o(42e-5)],soft:[o(58e-5,1),o(66e-5,1)],rail:e(.2,a=>{s(a,0,92,.03,.6),s(a,0,205,.02,.6),s(a,0,390,.013,.4),r(a,0,900,.011,.9)}),cue:e(.1,a=>{i(a,2e-4,.0011,.9),s(a,4e-4,430,.011,.42),s(a,4e-4,1080,.006,.24),r(a,0,1500,.004,.25)}),pot:e(.5,a=>{s(a,.03,118,.04,.9),r(a,.025,900,.02,.9),s(a,.03,310,.014,.3);for(let[l,c]of[[.125,.5],[.205,.3],[.262,.17]])i(a,l,8e-4,c),s(a,l,760,.008,c*.5),s(a,l,190,.02,c*.5)})}}var Cc=(n,t)=>Math.min(1,Math.max(0,n)/t)**.7;function Mp(n,t,e,i=1){if(e<.004)return;let s=Fe.createBufferSource(),r=Fe.createGain();s.buffer=n,s.playbackRate.value=i,r.gain.value=e,s.connect(r).connect(Bs),s.start(t),Os.push(s),s.onended=()=>{Os=Os.filter(o=>o!==s),r.disconnect()}}var mv=n=>n[Math.floor(Math.random()*n.length)],gv=()=>.96+Math.random()*.08;function _v(n,t){let e=[{k:"cue",t:0,v:.3+.6*Cc(n,8)}],i=null,s=()=>{if(!i)return;let r=Math.min(1,Math.sqrt(i.e)),o=Math.min(5,i.n);for(let a=0;a<o;a++)e.push({k:"hit",t:i.t+(a?.004*a+.002*(a%2):0),v:r*.8**a*(o>1?.9:.85)});i=null};for(let r of t)if(r.k==="hit"){let o=Cc(r.v,5);if(r.v<.03)continue;i&&r.t-i.t<.006?(i.e+=o*o*.5,i.n++):(s(),i={t:r.t,e:o*o,n:1})}else r.k==="rail"&&r.v>.1?e.push({k:"rail",t:r.t,v:.62*Cc(r.v,5)}):r.k==="pot"&&e.push({k:"pot",t:r.t,v:.4+.45*Cc(r.v,4)});return s(),e.sort((r,o)=>r.t-o.t)}function vp(n,t,e){if(e!==Pc||Fe.state!=="running")return;hi??(hi=Eu());let i=Fe.currentTime+(t-performance.now())/1e3;for(let s of n){let r=i+s.t;if(r<Fe.currentTime-.03)continue;let o=Math.max(r,Fe.currentTime);Mp(s.k==="hit"?mv(s.v>.34?hi.hard:hi.soft):hi[s.k],o,s.v,gv())}}var Ln={quiet(n){Tu!==n&&(Tu=n,Bs&&(Bs.gain.value=n?.4:.9))},unlock(){Ui()&&!hi&&(hi=Eu())},renew(){let n=Fe;Fe=null,Os=[],Pc++,Ui(),n&&setTimeout(()=>n.close().catch(()=>{}),400)},hush(){Pc++;for(let n of Os)try{n.stop()}catch{}Os=[]},shot(n,t,e){if(document.hidden||!Ui())return;let i=++Pc,s=_v(n,t);Fe.state==="running"?vp(s,e,i):Fe.resume().then(()=>vp(s,e,i)).catch(()=>{})},foul(){if(!Ui())return;let n=Fe.currentTime;Fs(230,n,.2,.16,"triangle",180),Fs(172,n+.17,.3,.16,"triangle",130)},turn(){if(!Ui())return;let n=Fe.currentTime;Fs(523,n,.16,.09,"triangle",523),Fs(784,n+.12,.26,.09,"triangle",784)},tick(){Ui()&&(hi??(hi=Eu()),Mp(hi.soft[0],Fe.currentTime,.3))},join(){if(!Ui())return;let n=Fe.currentTime;[392,440,587].forEach((t,e)=>Fs(t,n+e*.11,.42,.1,"triangle",t))},win(){if(!Ui())return;let n=Fe.currentTime;[523,659,784,1047].forEach((t,e)=>Fs(t,n+e*.13,.5,.1,"triangle",t))},lose(){if(!Ui())return;let n=Fe.currentTime;[392,330,262].forEach((t,e)=>Fs(t,n+e*.17,.45,.1,"triangle",t))},get waiting(){return Os.length}};var $o={s:"\u0627\u0644\u0633\u0627\u062F\u0629",t:"\u0627\u0644\u0645\u062E\u0637\u0637\u0629"},Cp={win:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0645\u062D\u062F\u062F",early:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0642\u0628\u0644 \u0645\u0627 \u064A\u062E\u0644\u0651\u0635 \u0645\u062C\u0645\u0648\u0639\u062A\u0647",foul8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0645\u0639 \u062E\u0637\u0623",pocket:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u062F\u062E\u0644\u062A \u0641\u064A \u062C\u064A\u0628 \u063A\u064A\u0631 \u0627\u0644\u0645\u062D\u062F\u062F",off8:"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0637\u0644\u0639\u062A \u0645\u0646 \u0627\u0644\u0637\u0627\u0648\u0644\u0629",resign:"\u0627\u0646\u0633\u062D\u0627\u0628"},xv=n=>n===1?"\u0628\u0627\u0642\u064A \u0643\u0631\u0629":n===2?"\u0628\u0627\u0642\u064A \u0643\u0631\u062A\u064A\u0646":`\u0628\u0627\u0642\u064A ${hn(n)} \u0643\u0631\u0627\u062A`,Le={x:1,y:0,a:0,b:0},Nn=0,jn=null,ks={b:null,p:null},os=null,Zo="",Fi=null,Qn={k:"",at:0,guess:!1},Au=!1,Ru=!1,Lc="",Tr=!1,Sp=0,Ic="",Pp=0,rs=()=>et.S.mode===2,Rr=()=>et.S.n+":"+et.S.q,Gn=()=>Yo(et.S),Ko=()=>et.S.on&&!Gn(),Dn=()=>et.mySeat()?.[0]??null,Cu=()=>Fi??et.S.g,Du=()=>1+Math.floor(Math.random()*2e9);function Qo(){let n=ss(et.S),t=n[0]+(n[1]==="1"?"2":"1");return rs()&&!et.present(n)&&et.present(t)?t:n}var as=()=>et.entered&&Ko()&&!_e.busy&&et.mySeat()===Qo(),Xe=()=>as()&&et.S.g.ph!=="pick",Nu=()=>as()&&et.S.g.ph==="pick",Pu=()=>Math.max(0,Date.now()-Qn.at),yv=n=>`${n.rule==="std"?"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u0627\u0644\u0631\u0633\u0645\u064A":"\u0627\u0644\u0642\u0627\u0646\u0648\u0646 \u062D\u0631"}\u060C ${n.clock?hn(n.clock)+" \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0636\u0631\u0628\u0629":"\u0628\u062F\u0648\u0646 \u0648\u0642\u062A"}\u060C \u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628 ${{long:"\u0637\u0648\u064A\u0644",short:"\u0642\u0635\u064A\u0631",none:"\u0645\u0642\u0641\u0648\u0644"}[n.aim]}`,_e=mp(jt("#board"),{light:(window.GAME_CFG??{}).light??(navigator.deviceMemory??8)<=2,auto:(window.GAME_CFG??{}).light===void 0,levels:(n=>n&&Date.now()-n.t<6048e5?{top:n.top,low:n.low}:{})(nn.get("level")),onLevel(n){nn.set("level",{...n,t:Date.now()})},onAim(n,t){Xe()&&Er(n,t)},onTap:Mv,onPlace(n,t){Xe()&&Kn(et.S.g)&&vv(n,t)},onPlaceEnd(){ui(!0)},onView({off:n,top:t}){Lu&&Up(Lu),jt("#reset").classList.toggle("show",n&&!!et.room),ti("#flip",t?"\u062E\u0644\u0641 \u0627\u0644\u0639\u0635\u0627":"\u0645\u0646 \u0641\u0648\u0642")},onSound(n,t,e){Ln.shot(n,t,e)},onEvent(n){n.k==="pot"&&Fi&&n.b&&n.b!==8&&(Fi={...Fi,pots:[...Fi.pots,n.b],b:Fi.b.map((t,e)=>e===n.b?null:t)},et.hud())}}),Nc=()=>jn??et.S.g.b[0]??[-.635-.12,0],Ip=()=>{let n=et.S.g.b.map(t=>t&&[...t]);return n[0]=Nc(),n};function Er(n,t){let e=Math.hypot(n,t)||1;Le={...Le,x:n/e,y:t/e},ls(!0),ui()}function Lp(n){let t=n*Math.PI/180;Er(Le.x*Math.cos(t)-Le.y*Math.sin(t),Le.x*Math.sin(t)+Le.y*Math.cos(t))}function vv(n,t){let e=et.S.g.b.map(i=>i&&[...i]);e[0]=null,jn=Ho(e,n,t,Ni(et.S.g)),_e.moveCue(...jn),ls(!0),ui()}function Ar(){let n=Sc(et.S.g,et.S.rule);if(!n)return null;let t=Ip(),e=t[0],i=Vo(t,e[0],e[1],Le.x,Le.y),s=n==="eight"?8:ks.b??i.hit;if(s===null||!t[s])return{b:s,p:ks.p};let r=ks.p;if(r===null){let o=i.hit===s?i.n:[t[s][0]-e[0],t[s][1]-e[1]],a=Math.hypot(...o)||1,l=-9;xn.forEach((c,h)=>{let d=c.x-t[s][0],u=c.y-t[s][1],f=Math.hypot(d,u),_=(d*o[0]+u*o[1])/f/a;_>l&&(l=_,r=h)})}return{b:s,p:r}}var zs="";function ls(n){if(!Xe())return;let t=et.S.g,e=Kn(t),i=Ar(),s=Ip();_e.setAim({...Le,p:Nn,guide:et.S.aim},n),_e.setMark({hand:e,kitchen:Ni(t),pockets:!!i,b:i&&et.S.rule==="std"?i.b:null,p:i?.p??null});let r=Vo(s,s[0][0],s[0][1],Le.x,Le.y),o=t.t,a=r.hit===null?null:Di(r.hit),l="";t.ph!=="break"&&a&&((Xo(t)?a==="e":Us(t,o)?a!=="e":a!==t.grp[o])?l=a==="e"?"\u0627\u0646\u062A\u0628\u0647: \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643\u060C \u0648\u0647\u0630\u0627 \u062E\u0637\u0623":"\u0627\u0646\u062A\u0628\u0647: \u0623\u0648\u0644 \u0643\u0631\u0629 \u0642\u062F\u0627\u0645\u0643 \u0645\u0648 \u0645\u0646 \u0645\u062C\u0645\u0648\u0639\u062A\u0643":t.ph==="kitchen"&&s[r.hit][0]<=-.635&&r.x<=-.635&&(l="\u0627\u0646\u062A\u0628\u0647: \u0647\u0630\u064A \u0627\u0644\u0643\u0631\u0629 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u0648\u0644\u0645\u0633\u0647\u0627 \u0645\u0628\u0627\u0634\u0631\u0629 \u062E\u0637\u0623")),l!==zs?(zs=l,et.hud()):Uu()}function Mv({ball:n,pocket:t,x:e,y:i}){if(Ln.unlock(),et.voice?.unlock(),!Xe())return;let s=Sc(et.S.g,et.S.rule);if(t!==null&&s){ks={...ks,p:t},ls(!0),ui(!0);return}let r=Nc();if(n!==null){let o=et.S.g.b[n];return s==="both"&&(ks={b:n,p:null}),Er(o[0]-r[0],o[1]-r[1])}Math.hypot(e-r[0],i-r[1])>.08&&Er(e-r[0],i-r[1])}function Sv(){let n=et.S.g;if(ks={b:null,p:null},Nn=0,Le={...Le,a:0,b:0},zs="",jn=null,Kn(n)){let o=n.b.map(l=>l&&[...l]),a=o[0];o[0]=null,jn=Ho(o,...a&&n.ph==="hand"?a:[-.635-.12,0],Ni(n)),_e.moveCue(...jn)}let t=Nc(),e=n.t,i=null,s=9;for(let o=1;o<16;o++)if(n.b[o]){let a=Di(o);if(n.ph!=="break"&&(Xo(n)?a==="e":Us(n,e)?a!=="e":a!==n.grp[e]))continue;let l=Math.hypot(n.b[o][0]-t[0],n.b[o][1]-t[1]);l<s&&(s=l,i=n.b[o])}let r=n.ph==="break"?[.635,0]:i??[.635,0];Er(r[0]-t[0],r[1]-t[1])}var bp=0,wp=null;function ui(n){if(!et.net||!Xe())return;let t=performance.now(),e=200-(t-bp);if(clearTimeout(wp),e>0){wp=setTimeout(()=>ui(n),e);return}bp=t;let i=s=>Math.round(s*1e5)/1e5;et.cast("c",{q:Rr(),x:i(Le.x),y:i(Le.y),p:i(Nn),a:i(Le.a),b:i(Le.b),at:jn&&jn.map(i),c:Ar()})}setInterval(()=>Xe()&&ui(!0),3e3);function bv(n,t){if(n.q!==Rr()||et.S.seats[Qo()]?.id!==t||t===et.me||_e.busy||![n.x,n.y,n.p,n.a,n.b].every(Number.isFinite))return;let e=!os;os={x:n.x,y:n.y,p:Math.min(1,Math.max(0,n.p)),a:n.a,b:n.b,at:Array.isArray(n.at)&&n.at.every(Number.isFinite)?n.at:null,c:n.c},os.at&&!_e.at(0)&&_e.moveCue(...os.at),_e.setAim({...os,guide:et.S.aim},e);let i=n.c&&Number.isInteger(n.c.p)&&n.c.p>=0&&n.c.p<6?n.c:null;_e.setMark({hand:!1,kitchen:!1,pockets:!1,p:i?i.p:null,b:i&&et.S.rule==="std"&&n.c.b>0&&n.c.b<16?n.c.b:null}),Uu()}function wv(){let n=Nn;if(Nn=0,Dc(),n<.04||!Xe())return ls(!0);let t=Ar(),e=Ac(et.S,{x:Le.x,y:Le.y,v:Tv(n),a:Le.a,b:Le.b,at:Kn(et.S.g)?jn:null,call:t});if(!e)return ls(!0);_e.setAim({...Le,p:n,guide:"none"},!0),et.commit(e.S)}var Tv=n=>.22+(ap-.22)*n**1.7;function Ev({boot:n}){let t=et.S,e=Rr(),i=Zo;if(t.sh&&!t.sh.r){let r=Rc({...t,q:t.q-1,g:{...t.g}},t.sh);t.sh.r=r.r}if(e!==Zo){Zo=e;let[r,o]=i.split(":").map(Number);_e.busy&&(_e.finish(),Ln.hush()),os=null,_e.setAim(null),_e.setMark({hand:!1,kitchen:!1,pockets:!1,b:null,p:null}),!n&&t.sh&&r===t.n&&o===t.q-1?(Fi={...Tp,b:t.sh.from},_e.play(t.sh,{onDone:()=>Av(e)})):(Fi=null,_e.place(t.g.b,r!==t.n||t.g.ph==="break"),Jo())}if(Tp=t.g,t.e&&Lc!==Iu()&&Dp(n),t.on&&!Au&&(Au=!0,et.sheet==="invite"&&!et.backTo&&et.show(null),et.entered&&!n&&(et.toast("\u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629"),Ln.join()),et.mySeat()&&et.entered&&!nn.get("seen")&&!et.sheet&&et.show("tips"),_e.busy||Jo()),et.mySeat()&&t.re.a&&t.re.b&&Gn()){et.S=Mu({...t,seed:t.seed}),Lc="",et.changed(!0);return}!Gn()&&et.sheet==="end"&&et.show(null);let s=Dn();Gn()&&s&&t.re[is(s)]&&!t.re[s]&&et.sheet===null&&Sp!==t.n&&!_e.busy&&(Sp=t.n,et.show("end"))}var Tp=null;function Av(n){if(n!==Rr())return;let t=et.S,e=t.sh;Fi=null;for(let r=0;r<16;r++){let o=_e.at(r),a=e.r.b[r];(!!o!=!!a||o&&Math.hypot(o[0]-a[0],o[1]-a[1])>1e-6)&&Pp++}_e.place(t.g.b);let i=e.by===Dn(),s=Gn();if(!s&&et.entered)if(e.foul){Ln.foul();let r=t.g.t===Dn()?"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F "+(Dn()?"\u062E\u0635\u0645\u0643":et.nameOf(ss(t)));et.toast(`\u062E\u0637\u0623: ${bc(e.foul)}.${t.g.ph==="pick"?"":" "+r+(t.g.ph==="kitchen"?" \u0648\u0631\u0627 \u0627\u0644\u062E\u0637":"")}`,4600)}else e.took?et.toast(i?`\u0635\u0627\u0631\u062A \u0644\u0643 ${$o[e.took]}`:Dn()?`\u0644\u0643 ${$o[t.g.grp[Dn()]]}`:`${$o[e.took]} \u0644\u0640${et.nameOf(ss(t))}`,4e3):e.say&&et.toast(e.say);Jo(),s&&Dp(!1),et.hud()}function Jo(){let n=Rr();Qn.k!==n&&(Qn={k:n,at:Date.now(),guess:Zo===""||!et.booted}),_e.setCan({aim:Xe(),hand:Xe()&&Kn(et.S.g)}),!et.S.g.b[0]&&Ko()&&_e.moveCue(-.635-.12,0);let t=as(),e=n+t;t&&Xe()&&Ic!==e&&(Ic=e,Sv(),!Ru&&et.entered&&et.S.q&&(Ln.turn(),navigator.userActivation?.hasBeenActive&&navigator.vibrate?.([45,60,45]))),t||(Ic=""),Ru=t,et.hud()}var Iu=()=>{let n=Gn();return n&&`${et.S.n}:${n.why}`};function Dp(n){let t=Iu();!t||Lc===t||(Lc=t,_e.setAim(null),_e.setMark({hand:!1,pockets:!1,p:null,b:null}),setTimeout(()=>{if(Iu()===t&&et.entered){let e=Gn(),i=Dn();n||(!i||e.win===i?Ln.win():Ln.lose()),["invite","people","join","guest"].includes(et.sheet)||et.show("end")}},n?0:900))}var Ep=-1;setInterval(()=>{let n=et.S.clock,t=jt("#clock");if(!et.room||(t.hidden=!n||!et.S.on||!!Gn(),t.hidden))return;let e=Ko()&&!_e.busy,i=e?n*1e3-Pu():n*1e3,s=Math.max(0,Math.ceil(i/1e3));if(ti("#clock",hn(s)),t.classList.toggle("run",e&&as()),t.classList.toggle("low",e&&i<8e3),!e||!et.links||document.hidden&&!as())return;as()&&s<=5&&s!==Ep&&(Ep=s,Ln.tick());let r=et.present(Qo());if(et.mySeat()&&(i<=0&&as()&&!Nn||i<(r?-7e3:-2500))){let o=et.S.g.t,a=bu(et.S,Du());a&&(et.commit(a),Ln.foul())}},250);var Ap=0,Rv=()=>{let n=et.S;n.tf&&n.tf===n.q&&Ap!==n.q&&(Ap=n.q,et.toast(`${bc("time")}. \u0627\u0644\u062F\u0648\u0631 \u0644\u0640${n.g.t===Dn()?"\u0643":et.nameOf(ss(n))}`.replace("\u0644\u0640\u0643","\u0644\u0643"),4200))},Cv=n=>`<i class="ball ${n>8?"t":""}" style="--c:${mc(n)}"><span>${n}</span></i>`;function Rp(n){let t=Cu().grp[n],e=t?Cu().pots.filter(i=>Di(i)===t):[];return t?`<b>${$o[t]}</b>${e.length?`<span class="tray">${e.map(Cv).join("")}</span>`:""}`:""}var Pv=n=>{let t=_e.view.port,e=xn[n];return t?`${n%3===1?"\u0627\u0644\u0648\u0633\u0637":e.x>0?"\u0627\u0644\u0631\u0643\u0646 \u0641\u0648\u0642":"\u0627\u0644\u0631\u0643\u0646 \u062A\u062D\u062A"} ${e.y>0?"\u064A\u0633\u0627\u0631":"\u064A\u0645\u064A\u0646"}`:`${e.y>0?"\u0641\u0648\u0642":"\u062A\u062D\u062A"} ${n%3===1?"\u0641\u064A \u0627\u0644\u0648\u0633\u0637":e.x>0?"\u064A\u0645\u064A\u0646":"\u064A\u0633\u0627\u0631"}`},Np="";function Uu(){let n=Xe()?Ar():os?.c,t=Np;n&&n.p!==null&&n.p!==void 0&&!zs&&(t=`${et.S.rule==="std"&&n.b!==8?n.b?`\u0627\u0644\u0643\u0631\u0629 ${hn(n.b)}`:"\u0628\u062F\u0648\u0646 \u0643\u0631\u0629":"\u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629"} \u0641\u064A \u062C\u064A\u0628 ${Pv(n.p)}${Xe()?". \u0627\u0636\u063A\u0637 \u062C\u064A\u0628 \u062B\u0627\u0646\u064A \u0644\u0648 \u062A\u0628\u064A":""}`),ti("#hint",zs&&Xe()?zs:t)}function Iv(){let n=et.S,t=Cu(),e=et.mySeat(),i=Dn(),s=Gn(),r=Qo(),o=as(),a=et.entered&&!e,l=rs(),c=i??"a",h=is(c),d=_e.busy,u="",f="",_=et.nameOf(r);if(!et.links)u=et.net?"\u0646\u0648\u0635\u0651\u0644\u0643 \u0628\u0627\u0644\u062C\u0644\u0633\u0629\u2026":"";else if(et.kind==="p"&&a&&!n.on)u="\u0646\u062C\u0647\u0651\u0632 \u0645\u0642\u0639\u062F\u0643\u2026";else if(!n.on)u=l?`\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646\u060C ${hn(et.seatsNow().filter(M=>n.seats[M]).length)} \u0645\u0646 \u0664`:a?"\u0645\u0627 \u0628\u062F\u0623\u062A \u0627\u0644\u0644\u0639\u0628\u0629 \u0644\u0644\u062D\u064A\u0646":"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0635\u0627\u062D\u0628\u0643\u2026";else if(d)u=n.sh?.by===i?l?"\u0636\u0631\u0628\u0629 \u0641\u0631\u064A\u0642\u0643":"\u0636\u0631\u0628\u062A\u0643":l||a?"\u0627\u0644\u0643\u0631\u0627\u062A \u062A\u062A\u062D\u0631\u0643":"\u0636\u0631\u0628\u0629 \u062E\u0635\u0645\u0643";else if(s)u=i?s.win===i?l?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":l?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${l?s.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf(s.win+"1")}`,f=Cp[s.why];else if(t.ph==="pick")u=o?"\u0627\u062E\u062A\u0631":`${_} \u064A\u062E\u062A\u0627\u0631`,f=n.sh?.say??"";else{u=o?t.ph==="break"?"\u062F\u0648\u0631\u0643\u060C \u0627\u0643\u0633\u0631":"\u062F\u0648\u0631\u0643":`\u062F\u0648\u0631 ${_}`;let M=i&&t.grp[i];o&&Kn(t)?f=Ni(t)?"\u062D\u0637 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0631\u0627 \u0627\u0644\u062E\u0637\u060C \u062B\u0645 \u0635\u0648\u0651\u0628 \u0648\u0627\u0636\u0631\u0628":"\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F\u0643: \u0627\u0633\u062D\u0628\u0647\u0627 \u0644\u0644\u0645\u0643\u0627\u0646 \u0627\u0644\u0644\u064A \u062A\u0628\u064A":o&&ss(n)!==e?f=`\u062A\u0644\u0639\u0628 \u0639\u0646 ${et.nameOf(ss(n))} \u0644\u064A\u0646 \u064A\u0631\u062C\u0639`:M?f=Us(t,i)?"\u062E\u0644\u0651\u0635\u062A \u0645\u062C\u0645\u0648\u0639\u062A\u0643\u060C \u0628\u0627\u0642\u064A \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629":`\u0644\u0643 ${$o[M]}\u060C ${xv(Mc(t,i))}`:t.ph!=="break"&&(f="\u0627\u0644\u0637\u0627\u0648\u0644\u0629 \u0645\u0641\u062A\u0648\u062D\u0629: \u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0627\u0644\u0645\u062C\u0645\u0648\u0639\u0629"),a&&(f="\u0623\u0646\u062A \u0636\u064A\u0641: \u062A\u0634\u0648\u0641 \u0648\u062A\u0633\u0645\u0639 \u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646")}ti("#status",u),Np=f,document.body.classList.toggle("mine",o),document.body.classList.toggle("can",Xe()&&!et.sheet),o||(zs=""),Uu();let b=M=>et.seatsNow().filter(v=>v[0]===M).map(v=>et.chip(v,Ko()&&r===v?"turn":"")).join("");fs("#foeWho",b(h)),fs("#foeSide",Rp(h)),jt("#mates").hidden=!(l||a),fs("#meWho",l||a?b(c):""),fs("#meSide",Rp(c));let m=jt("#picks"),g=Nu();m.hidden=!g,g&&fs("#picks",wr[t.pk.k].map(([M,v])=>`<button data-pick="${M}">${v}</button>`).join(""));let x=jt("#spin");if(x.hidden=!Xe(),x.style.setProperty("--a",Le.a),x.style.setProperty("--b",Le.b),_e.setCan({aim:Xe(),hand:Xe()&&Kn(n.g)}),Rv(),!d&&Zo){let M=Rr()+o;(o!==Ru||o&&Xe()&&Ic!==M)&&Jo()}}var Lu=null;function Up(n){Lu=n;let t=_e.rect(),e=jt("#pow").style,i=jt("#fine").style,s=(o,a,l)=>Math.max(a,Math.min(l,o)),r=(t.port?t.h:t.w)/2-t.s*.2;if(jt("#fine").classList.toggle("h",!t.port),t.port){let o=t.y+t.h/2+t.s*.085,a=r-t.s*.06;Object.assign(e,{top:o+"px",height:a+"px",left:Math.min(innerWidth-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{top:o+"px",height:a+"px",left:Math.max(2,t.x+t.rail-46)+"px",width:"44px"})}else{let o=t.h-t.s*.42;Object.assign(e,{top:t.y+t.s*.21+"px",height:o+"px",left:Math.min(innerWidth-n.col-46,t.x+t.w-t.rail+2)+"px",width:"44px"}),Object.assign(i,{left:t.x+t.w/2+t.s*.085+"px",width:r-t.s*.06+"px",top:(_e.view.top?Math.min(innerHeight-46,t.y+t.h-t.rail+2):innerHeight-50)+"px",height:"44px"})}}var Lv=()=>["a","b"].map((n,t)=>({h:`\u0627\u0644\u0641\u0631\u064A\u0642 ${hn(t+1)}`,seats:et.seatsNow().filter(e=>e[0]===n)})),et=$u({sfx:Ln,title:["\u0628\u0644\u064A\u0627\u0631\u062F\u0648","Billiards"],defaults:{mode:1,rule:"free",clock:0,aim:"long"},fresh:qo,valid:wc,merge:vu,stamp:yu,newerPerm:Tc,seats:n=>yc[n.mode],groups:Lv,showSeats:()=>rs(),twoTeams:rs,nameFor:n=>et.S.mode===1?et.mySeat()?"\u062E\u0635\u0645\u0643":n==="a1"?"\u0627\u0644\u0644\u0627\u0639\u0628 \u0661":"\u0627\u0644\u0644\u0627\u0639\u0628 \u0662":"\u0644\u0627\u0639\u0628 "+hn(yc[2].indexOf(n)+1),resumable:n=>n.on&&!Yo(n),isOver:()=>!!Gn(),canStart:()=>rs()&&["b1","b2"].some(et.present),ruleText:yv,onState:Ev,hud:Iv,create:(n,t,e)=>{let i=qo({...t,sv:1,h:n,seed:Du()});return i.seats={...i.seats,a1:{id:n,nm:e}},i},keep:()=>Qn,restore(n){n?.k&&(Qn=n)},hiExtra:()=>({tk:Qn.k,el:Pu()}),onHi(n){Qn.guess&&n.tk===Qn.k&&n.el>Pu()&&(Qn.at=Date.now()-Math.min(n.el,12e4),Qn.guess=!1)},onMsg(n,t,e){n==="c"&&bv(t,e)},onEnter(n){Au=et.S.on&&n!=="new",(n==="in"||n==="new"||n==="back")&&(_e.view.top||_e.setTop(!0)),n==="in"&&et.S.on&&!_e.busy&&setTimeout(Jo,0)},words:{home:"\u0627\u0644\u0643\u0631\u0629 \u0668\u060C \u0644\u0627\u0639\u0628 \u0636\u062F \u0644\u0627\u0639\u0628 \u0623\u0648 \u0641\u0631\u064A\u0642\u064A\u0646\u060C \u0628\u0631\u0627\u0628\u0637 \u0648\u0627\u062D\u062F\u060C \u0648\u062A\u062A\u0643\u0644\u0645\u0648\u0646 \u0648\u0623\u0646\u062A\u0645 \u062A\u0644\u0639\u0628\u0648\u0646.",pLink:()=>rs()?"\u0643\u0644 \u0648\u0627\u062D\u062F \u064A\u062E\u062A\u0627\u0631 \u0641\u0631\u064A\u0642\u0647":"\u0623\u0648\u0644 \u0648\u0627\u062D\u062F \u064A\u0641\u062A\u062D\u0647 \u064A\u0644\u0639\u0628 \u0636\u062F\u0643",gLink:"\u064A\u0634\u0648\u0641\u0648\u0646 \u0627\u0644\u0644\u0639\u0628 \u0648\u064A\u0633\u0645\u0639\u0648\u0646\u0643\u0645\u060C \u0648\u0645\u0627 \u064A\u0644\u0639\u0628\u0648\u0646",start:()=>"\u0627\u0628\u062F\u0623 \u0628\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646 \u0627\u0644\u0645\u0648\u062C\u0648\u062F\u064A\u0646",waits:"\u0647\u0648 \u064A\u0646\u062A\u0638\u0631\u0643 \u0639\u0644\u0649 \u0627\u0644\u0637\u0627\u0648\u0644\u0629."},setup:n=>`${Dr("mode","\u0627\u0644\u0644\u0627\u0639\u0628\u064A\u0646",[[1,"\u0644\u0627\u0639\u0628 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"],[2,"\u0644\u0627\u0639\u0628\u064A\u0646 \u0644\u0643\u0644 \u0641\u0631\u064A\u0642"]],n.mode)}${Dr("rule","\u0627\u0644\u0642\u0627\u0646\u0648\u0646",[["free","\u062D\u0631"],["std","\u0631\u0633\u0645\u064A"]],n.rule)}<p class="sub">${n.rule==="std"?"\u0643\u0644 \u0636\u0631\u0628\u0629 \u062A\u062D\u062F\u062F \u0627\u0644\u0643\u0631\u0629 \u0648\u0627\u0644\u062C\u064A\u0628.":"\u062A\u062D\u062F\u062F \u062C\u064A\u0628 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0628\u0633."}</p>${Dr("clock","\u0648\u0642\u062A \u0627\u0644\u0636\u0631\u0628\u0629",[[0,"\u0628\u062F\u0648\u0646"],[30,"\u0663\u0660 \u062B\u0627\u0646\u064A\u0629"],[60,"\u0666\u0660 \u062B\u0627\u0646\u064A\u0629"]],n.clock)}${Dr("aim","\u062E\u0637 \u0627\u0644\u062A\u0635\u0648\u064A\u0628",[["long","\u0637\u0648\u064A\u0644"],["short","\u0642\u0635\u064A\u0631"],["none","\u0628\u062F\u0648\u0646"]],n.aim)}`,tips:()=>[["\u0627\u0644\u062A\u0635\u0648\u064A\u0628:","\u0627\u0633\u062D\u0628 \u0623\u0635\u0628\u0639\u0643 \u0641\u064A \u0623\u064A \u0645\u0643\u0627\u0646 \u062D\u0648\u0644 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u0644\u0639\u0635\u0627 \u062A\u0644\u0641 \u0645\u0639\u0643. \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u062F\u0631\u0651\u062C \u0644\u0644\u0636\u0628\u0637 \u0627\u0644\u062F\u0642\u064A\u0642."],["\u0627\u0644\u0642\u0648\u0629:","\u0627\u0633\u062D\u0628 \u0627\u0644\u0634\u0631\u064A\u0637 \u0627\u0644\u0645\u0644\u0648\u0651\u0646 \u0644\u062A\u062D\u062A \u0648\u0627\u0641\u0644\u062A\u0647. \u062A\u0631\u062C\u0651\u0639\u0647 \u0644\u0644\u0628\u062F\u0627\u064A\u0629 \u062A\u0644\u063A\u064A \u0627\u0644\u0636\u0631\u0628\u0629."],["\u0645\u0643\u0627\u0646 \u0627\u0644\u0636\u0631\u0628:","\u0627\u0636\u063A\u0637 \u0635\u0648\u0631\u0629 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0648\u0627\u062E\u062A\u0631 \u0648\u064A\u0646 \u062A\u0636\u0631\u0628\u0647\u0627."],["\u0627\u0644\u0641\u0648\u0632:","\u0623\u0648\u0644 \u0643\u0631\u0629 \u062A\u062F\u062E\u0644 \u062A\u062D\u062F\u062F \u0644\u0643 \u0627\u0644\u0633\u0627\u062F\u0629 \u0623\u0648 \u0627\u0644\u0645\u062E\u0637\u0637\u0629. \u062E\u0644\u0651\u0635\u0647\u0627\u060C \u062B\u0645 \u062F\u062E\u0651\u0644 \u0627\u0644\u062B\u0645\u0627\u0646\u064A\u0629 \u0641\u064A \u0627\u0644\u062C\u064A\u0628 \u0627\u0644\u0644\u064A \u062A\u062D\u062F\u062F\u0647."],["\u0627\u0644\u062E\u0637\u0623:","\u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u062A\u062F\u062E\u0644\u060C \u0623\u0648 \u062A\u0644\u0645\u0633 \u0643\u0631\u0629 \u062E\u0635\u0645\u0643 \u0623\u0648\u0644\u060C \u0623\u0648 \u0645\u0627 \u062A\u0648\u0635\u0644 \u0623\u064A \u0643\u0631\u0629 \u0644\u0644\u062D\u0627\u0641\u0629. \u0648\u0642\u062A\u0647\u0627 \u0627\u0644\u0628\u064A\u0636\u0627\u0621 \u0628\u064A\u062F \u062E\u0635\u0645\u0643."]],sheets:{menu(){let n=Dn(),t=Ko()&&n;return`<h2>\u062E\u064A\u0627\u0631\u0627\u062A</h2><div class="list">${Ee("invite",et.full()?"\u0627\u062F\u0639\u064F \u0636\u064A\u0648\u0641":"\u0627\u062F\u0639\u064F \u0644\u0627\u0639\u0628\u064A\u0646 \u0623\u0648 \u0636\u064A\u0648\u0641")}${Ee("people",et.amBoss()?"\u0627\u0644\u062D\u0636\u0648\u0631 \u0648\u0645\u0627\u064A\u0643\u0627\u062A \u0627\u0644\u0636\u064A\u0648\u0641":"\u0627\u0644\u062D\u0636\u0648\u0631")}${Ee("tips","\u0643\u064A\u0641 \u0623\u0644\u0639\u0628")}${t?Ee("quit",Tr?"\u0645\u062A\u0623\u0643\u062F\u061F \u0627\u0636\u063A\u0637 \u0645\u0631\u0629 \u062B\u0627\u0646\u064A\u0629 \u0644\u0644\u0627\u0646\u0633\u062D\u0627\u0628":rs()?"\u0627\u0646\u0633\u062D\u0627\u0628 \u0627\u0644\u0641\u0631\u064A\u0642":"\u0627\u0646\u0633\u062D\u0628","danger"):""}${Ee("close","\u0631\u062C\u0648\u0639 \u0644\u0644\u0639\u0628\u0629")}</div>`},end(){let n=Gn();if(!n)return"";let t=Dn(),e=rs(),i=Ec(et.S),[s,r]=t==="b"?[i[1],i[0]]:i,o=e?n.win==="a"?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf(n.win+"1"),a=t?n.win===t?e?"\u0641\u0627\u0632 \u0641\u0631\u064A\u0642\u0643":"\u0641\u0632\u062A":e?"\u0641\u0627\u0632 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A":"\u0641\u0627\u0632 \u062E\u0635\u0645\u0643":`\u0641\u0627\u0632 ${o}`,l=n.why==="resign"&&t?n.win===t?e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u062B\u0627\u0646\u064A \u0627\u0646\u0633\u062D\u0628":"\u062E\u0635\u0645\u0643 \u0627\u0646\u0633\u062D\u0628":"\u0627\u0646\u0633\u062D\u0628\u062A \u0645\u0646 \u0627\u0644\u0644\u0639\u0628\u0629":Cp[n.why],c=et.S.n>1?`<p>\u0627\u0644\u0645\u062C\u0645\u0648\u0639 \u0628\u0639\u062F ${et.S.n===2?"\u0644\u0639\u0628\u062A\u064A\u0646":hn(et.S.n)+(et.S.n>10?" \u0644\u0639\u0628\u0629":" \u0623\u0644\u0639\u0627\u0628")}: ${t?`${e?"\u0641\u0631\u064A\u0642\u0643":"\u0623\u0646\u062A"} ${hn(s)}\u060C ${e?"\u0627\u0644\u062B\u0627\u0646\u064A":"\u062E\u0635\u0645\u0643"} ${hn(r)}`:`${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0661":et.nameOf("a1")} ${hn(i[0])}\u060C ${e?"\u0627\u0644\u0641\u0631\u064A\u0642 \u0662":et.nameOf("b1")} ${hn(i[1])}`}.</p>`:"";return`<h2>${a}</h2><p>${l}.</p>${c}<div class="row">${t?Ee("again",et.S.re[t]?"\u0628\u0627\u0646\u062A\u0638\u0627\u0631 \u0627\u0644\u0637\u0631\u0641 \u0627\u0644\u062B\u0627\u0646\u064A\u2026":et.S.re[is(t)]?"\u064A\u0628\u0648\u0646 \u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629\u060C \u0627\u0628\u062F\u0623":"\u0644\u0639\u0628\u0629 \u062B\u0627\u0646\u064A\u0629","main"):""}${Ee("close","\u0634\u0641 \u0627\u0644\u0637\u0627\u0648\u0644\u0629")}</div>`}},act:{quit(){if(!Tr){Tr=!0,et.show("menu",!0),setTimeout(()=>{Tr=!1,et.sheet==="menu"&&et.show("menu",!0)},4e3);return}Tr=!1,et.show(null),et.commit({...et.S,e:{r:"resign",by:Dn()}})},again(){et.commit({...et.S,re:{...et.S.re,[Dn()]:1}}),et.sheet==="end"&&et.show("end",!0)}},onMenu(){if(Gn()&&et.sheet===null)return et.backTo=null,et.show("end"),!0;Tr=!1},onSheet(){setTimeout(()=>et.hud(),0)},inset(n){let t=n.home,e=Math.min(n.sheet,n.H*.62);_e.setInset(n.wide?{t:8,b:8,l:8,r:(t?Math.max(n.sheetW,n.col):n.col)+8}:{t:t?14:n.foe+5,b:t?e+8:n.dock+5,l:7,r:7}),Up(n)}}),Dc=()=>{let n=jt("#pow");n.style.setProperty("--p",Nn),ti("#powN",Nn?hn(Math.round(Nn*100)):"\u0627\u0644\u0642\u0648\u0629"),n.setAttribute("aria-valuenow",Math.round(Nn*100))};Dc();{let n=jt("#pow"),t=null;n.addEventListener("pointerdown",e=>{Xe()&&(Ln.unlock(),n.setPointerCapture(e.pointerId),t={id:e.pointerId,y:e.clientY})}),n.addEventListener("pointermove",e=>{!t||e.pointerId!==t.id||(Nn=Math.max(0,Math.min(1,(e.clientY-t.y)/(n.offsetHeight*.8))),Dc(),ls(!0),ui())}),n.addEventListener("pointerup",e=>{t&&(t=null,wv())}),n.addEventListener("pointercancel",()=>{t=null,Nn=0,Dc(),ls(!0),ui(!0)})}{let n=jt("#fine"),t=null,e=0;n.addEventListener("pointerdown",i=>{Xe()&&(n.setPointerCapture(i.pointerId),t=[i.clientX,i.clientY])}),n.addEventListener("pointermove",i=>{if(!t)return;let s=n.classList.contains("h"),r=s?i.clientX-t[0]:i.clientY-t[1];t=[i.clientX,i.clientY],e=(e+r)%12,n.style.setProperty("--o",e),Lp(r*.035)});for(let i of["pointerup","pointercancel"])n.addEventListener(i,()=>{t=null,ui(!0)})}{let n=jt("#spinPop"),t=jt("#spinBall"),e=(o,a)=>{let l=Math.hypot(o,a),c=l>.3?.3/l:1;Le={...Le,a:o*c/.6,b:a*c/.6},i(),ls(!0),ui()},i=()=>{t.style.setProperty("--a",Le.a*.6),t.style.setProperty("--b",Le.b*.6);let o=jt("#spin").style;o.setProperty("--a",Le.a*.6),o.setProperty("--b",Le.b*.6)};jt("#spin").onclick=()=>{Xe()&&(i(),n.hidden=!1)};let s=!1,r=o=>{let a=t.getBoundingClientRect();e((o.clientX-a.left)/a.width-.5,.5-(o.clientY-a.top)/a.height)};t.addEventListener("pointerdown",o=>{s=!0,t.setPointerCapture(o.pointerId),r(o)}),t.addEventListener("pointermove",o=>s&&r(o));for(let o of["pointerup","pointercancel"])t.addEventListener(o,()=>s=!1);jt("#spinMid").onclick=()=>e(0,0),jt("#spinOk").onclick=()=>n.hidden=!0,n.addEventListener("click",o=>{o.target===n&&(n.hidden=!0)})}jt("#picks").onclick=n=>{let t=n.target.closest("[data-pick]")?.dataset.pick;if(!t||!Nu())return;let e=Su(et.S,t,Du());e&&et.commit(e)};jt("#flip").onclick=()=>{_e.setTop(!_e.view.top),nn.set("cue",!_e.view.top)};jt("#reset").onclick=()=>_e.resetView();addEventListener("keydown",n=>{if(n.target.tagName!=="INPUT"){if(n.key==="Escape"&&["menu","install","qr","people","tips"].includes(et.sheet))return et.sheet==="tips"?et.ACT.tipsOk():et.ACT.close();Xe()&&(n.key==="ArrowLeft"||n.key==="ArrowRight")&&(n.preventDefault(),Lp((n.key==="ArrowLeft"?1:-1)*(n.shiftKey?1:.1)))}});_e.place(vc(7),!0);_e.setTop(!1,!0);_e.start();et.start();window.__game={A:et,stage:_e,Q:wu,get S(){return et.S},get me(){return et.me},get links(){return et.links},get drift(){return Pp},get aim(){return Le},get T(){return Qn},mySeat:et.mySeat,boss:et.boss,guests:et.guests,peers:et.peers,canShoot:Xe,canPick:Nu,mover:Qo,call:Ar,get power(){return Nn},get spot(){return jn},get remote(){return os},aimAt(n,t){let e=Nc();Er(n-e[0],t-e[1])},shoot(n,t,e,i={}){let s=Ac(et.S,{x:n,y:t,v:e,a:0,b:0,at:Kn(et.S.g)?jn:null,call:Ar(),...i});return s&&et.commit(s.S),!!s}};{let n=0,t=window.requestIdleCallback??(i=>setTimeout(i,50)),e=()=>{_e.busy||n++>3||(dc(Wo(n,"a").b,{x:1,y:.01*n,v:5+n,a:0,b:0}),setTimeout(()=>t(e),350))};setTimeout(()=>t(e),1500)}})();
