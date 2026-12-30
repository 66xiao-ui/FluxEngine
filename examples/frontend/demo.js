'use strict';
const $=id=>document.getElementById(id);
let pending=null;
window.fluxDemoMetrics=null;
function setStatus(s){$('status').textContent=s;}
function frame(){return new Promise(resolve=>requestAnimationFrame(resolve));}
async function submitOrWait(path,options,start){
  window.fluxDemoMetrics=null;
  $('calculate').disabled=true;$('resume').disabled=true;setStatus('正在计算…');
  try{
    const response=await fetch(path,{...options,cache:'no-store'});
    const gotHeaders=performance.now();
    const data=await response.json();const gotJson=performance.now();
    if(!response.ok)throw new Error(data.error??('HTTP '+response.status));
    if(data.status==='pending'){
      pending=data.request_id;setStatus('已受理，后台继续处理');$('resume').hidden=false;
    }else if(data.status==='succeeded'){
      pending=null;$('resume').hidden=true;setStatus('已完成');
      for(const k of ['count','sum','min','max','mean'])$(k).textContent=String(data.result[k]);
    }else{pending=null;$('resume').hidden=true;setStatus(data.status??'处理失败');}
    $('fetch-ms').textContent=(gotJson-start).toFixed(2)+' ms';
    $('engine-ms').textContent=Number(data.engine_ms).toFixed(2)+' ms';
    const domDone=performance.now();
    $('render-ms').textContent=(domDone-gotHeaders).toFixed(2)+' ms';
    await frame();await frame();
    const visible=performance.now();
    $('visible-ms').textContent=(visible-start).toFixed(2)+' ms';
    window.fluxDemoMetrics={status:data.status,engine_ms:data.engine_ms,headers_ms:gotHeaders-start,
      fetch_ms:gotJson-start,json_dom_ms:domDone-gotHeaders,frame_wait_ms:visible-domDone,visible_ms:visible-start};
  }catch(e){setStatus('请求失败：'+String(e.message));window.fluxDemoMetrics={status:'error',error:String(e.message)};}
  finally{$('calculate').disabled=false;$('resume').disabled=false;}
}
$('calculate').addEventListener('click',()=>{
  const t=performance.now();
  const v=$('numbers').value.split(',').map(x=>Number(x.trim()));
  if(v.length<1||v.length>64||v.some(x=>!Number.isSafeInteger(x)||Math.abs(x)>1000000000)){setStatus('请输入1至64个有效整数');return;}
  const request_id=crypto.randomUUID();
  submitOrWait('/api/stats',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({request_id,numbers:v})},t);
});
$('resume').addEventListener('click',()=>{
  if(pending)submitOrWait('/api/stats/'+pending+'/wait',{method:'GET'},performance.now());
});
