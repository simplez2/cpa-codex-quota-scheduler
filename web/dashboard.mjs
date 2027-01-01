import { resourceBase, readPanelKey, validKey, decodeStored, rememberPanelKey, readRememberedPanelKey, clearPanelSession, panelSessionName } from './session.mjs';
import { createSettingsEditor, weeklyAllocationLabel, continuitySummary } from './settings.mjs';
import { concurrencyView, waitReasons, availableQuota } from './concurrency.mjs';
import { weeklyBudgetPercentPerMinute, formatWeeklyBudgetRate } from './budget.mjs';
import { quotaPriorityText, resetCreditsText, resetCreditView, observedResetsText, compareAccountPriorities } from './priority.mjs';
import { poolWindowView } from './pool.mjs';
import { createPanelMotion } from './motion.mjs';
import { warmupRecords } from './warmup-history.mjs';

const $ = id => document.getElementById(id);
const motion = createPanelMotion();
const base = resourceBase(location.href);
const endpoint = base + '/v0/management/plugins/codex-quota-scheduler/scheduler-status';
const bansEndpoint = base + '/v0/management/plugins/codex-quota-scheduler/bans';
const plans = {team_standard:'Team Standard',team_premium:'Team Premium',plus:'Plus',pro_5x:'Pro 5x',pro_20x:'Pro 20x'};
const upstreamPlans = {team:'Team Standard',self_serve_business_prolite:'Team Premium',plus:'Plus'};
const reasons = {weekly_budget_rebalance:'按周日均预算重新平衡',weekly_remaining_rebalance:'按周余量重新平衡',manual:'手动选择',manual_selection:'手动选择',manual_cleared:'恢复自动调配',initial:'首次选择',active_missing:'当前账号已不可用',quota_exhausted:'额度已用尽',new_session_priority:'新会话按额度池和重置时间选择',five_hour_reset_priority:'优先消耗更早重置的5h额度'};
const warmupStates = {confirmed:'已确认激活',pending_confirmation:'等待额度确认',attempted:'已尝试',blocked:'已停止重试',failed:'等待重试'};
const epochAccountStates = {pending:'等待预热',natural:'真实调用已激活',warmed:'自动预热已完成',blocked:'需处理后重试'};
const accountDisclosures = new Map();
let state = null, key = '', manual = false, busy = false, timer = null, failures = 0, authEpoch = 0, operating = false;
let feedbackTimer = null;
let storedKey = readStoredKey();
let currentView = 'overview', pendingOperation = null;
let pendingRemember = false;
const editor = createSettingsEditor({api,notify:feedback,onView:showView,onSaved:async saved=>{if(saved)await refresh(true);}});

function readStoredKey() {
  try { return readRememberedPanelKey(localStorage,base,location.host,navigator.userAgent)||readPanelKey(localStorage, base, location.host, navigator.userAgent); } catch { return ''; }
}
function forgetLogin() { try {clearPanelSession(localStorage,base);} catch { /* Storage is optional. */ }pendingRemember=false; }
function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = String(text);
  return node;
}
function timestamp(value) {
  const date = new Date(value);
  return value && Number.isFinite(date.getTime()) && date.getFullYear() > 2000 ? date : null;
}
function dateText(value) {
  const date = timestamp(value);
  return date ? date.toLocaleString('zh-CN', {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}) : '尚无记录';
}
function age(value) {
  const date = timestamp(value);
  if (!date) return '尚未查询';
  const mins = Math.max(0, Math.floor((Date.now() - date.getTime()) / 60000));
  return mins < 1 ? '刚刚' : mins < 60 ? mins + ' 分钟前' : Math.floor(mins / 60) + ' 小时前';
}
function resetText(window) {
  if (!window.cycle_started || window.placeholder_reset) return '周期尚未开始';
  const reset = timestamp(window.reset_at);
  if (!reset) return '重置时间未知';
  if (reset <= new Date()) return '已到重置时间，等待查询确认';
  return dateText(window.reset_at) + ' 重置';
}
function countdown(value, prefix='剩余 ') {
  const node=element('span','subtext'); node.dataset.countdown=value; node.dataset.prefix=prefix; updateCountdown(node); return node;
}
function updateCountdown(node) {
  const target=timestamp(node.dataset.countdown); if(!target){node.textContent='等待下一轮校验';return;}
  let seconds=Math.max(0,Math.ceil((target.getTime()-Date.now())/1000));
  if(!seconds){node.textContent='已到时间，等待调度校验';return;}
  const days=Math.floor(seconds/86400); seconds%=86400; const hours=Math.floor(seconds/3600); seconds%=3600;
  node.textContent=node.dataset.prefix+(days?days+'天 ':'')+String(hours).padStart(2,'0')+':'+String(Math.floor(seconds/60)).padStart(2,'0')+':'+String(seconds%60).padStart(2,'0');
}
function warmupWait(account, cell) {
 const five=(account.windows||[]).find(w=>w.window==='5h');
 const phase=account.five_hour_phase;
 if(!five)return;
 if(phase?.cycle_generation){
  const mode=phase.anchor_mode==='FIRST_USE_AFTER_RESET'?'首次使用重新锚定已确认':phase.anchor_mode==='FIXED_PROVIDER_WINDOW'?'官方固定周期':'官方锚定方式待确认';
  const observed=element('span','subtext',observedResetsText(phase)+' · '+mode);
  observed.title='根据已观察到的官方窗口变化记录；当前周内可能漏记，周重置或状态丢失后重新计数。它不是官方可用重置卡次数，也不决定调度优先级。';
  cell.append(observed);
 }
 if(state.warmup_enabled && phase?.state==='idle_activation_deferred' && timestamp(phase.activate_not_before)>new Date()){
  cell.append(element('span','subtext','闲置凭据等待错峰预热；真实请求立即使用'),countdown(phase.activate_not_before,'错峰预热倒计时 '));return;
 }
 if(!five || (five.cycle_started && !five.placeholder_reset))return;
 if(!state.warmup_enabled){cell.append(element('span','subtext','预热已关闭；实际调用可启动周期'));return;}
 const entry=(state.warmups||[]).find(w=>w.auth_id===account.auth_id && w.window==='5h');
 const epochAccount=(state.quota_epoch?.accounts||[]).find(item=>item.auth_id===account.auth_id);
 if(epochAccount?.state==='natural'||epochAccount?.state==='warmed')return;
 if(epochAccount?.state==='pending')cell.append(element('span','subtext','当前最大周期已确认，正在等待本账号激活'));
 if(entry?.blocked){cell.append(element('span','subtext','预热暂停：需在预热管理允许重试'));return;}
 if(entry && timestamp(entry.suppress_until)>new Date()) {cell.append(element('span','subtext',entry.error?'预热失败或结果待确认':'已有周期记录，抑制重复预热'),countdown(entry.suppress_until,'最早重新校验 '));return;}
 const own=state.warmup_accounts?.[account.auth_id]||{};
 cell.append(element('span','subtext','本账号24小时预热 '+(own.attempts_last_24h??0)+' / '+(own.max_per_day??'—')));
 const traffic=own.hold_reason?own:(state.warmup_traffic||{});
 const reasons={min_interval:'等待全局预热间隔',daily_budget:'等待本账号24小时预热预算恢复',failure_backoff:'等待预热失败退避',uncertain_outcome:'等待前次预热结果确认',manual_retry_required:'预热暂停：需人工确认'};
 if(traffic.hold_reason){cell.append(element('span','subtext',reasons[traffic.hold_reason]||traffic.hold_reason));if(timestamp(traffic.next_allowed_at))cell.append(countdown(traffic.next_allowed_at,'最早准入 '));return;}
 cell.append(element('span','subtext','等待额度校验和预热调度；尚未确认启动'));
 const poll=state.quota_polls?.[account.auth_id];
 if(poll?.AttemptedAt && !account.fresh){const at=timestamp(poll.AttemptedAt);if(at)cell.append(countdown(new Date(at.getTime()+15*60000).toISOString(),'预热校验最早 '));}
}
function adqNumber(value, digits=2) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits).replace(/\.?0+$/,'') : '未知';
}
function adqPercent(value) {
  return typeof value === 'number' && Number.isFinite(value) ? (value * 100).toFixed(1).replace(/\.0$/,'') + '%' : '未知';
}
function durationText(seconds) {
  if (typeof seconds !== 'number' || !Number.isFinite(seconds) || seconds < 0) return '未知';
  let remaining = Math.ceil(seconds);
  const days = Math.floor(remaining / 86400); remaining %= 86400;
  const hours = Math.floor(remaining / 3600); remaining %= 3600;
  const minutes = Math.floor(remaining / 60); const secs = remaining % 60;
  return (days ? days + '天 ' : '') + String(hours).padStart(2,'0') + ':' + String(minutes).padStart(2,'0') + ':' + String(secs).padStart(2,'0');
}
function adqProviderText(value) {
  const labels = {healthy:'正常',overload:'上游过载',auth_failed:'认证失败',quota_exhausted:'额度耗尽',unknown:'未知'};
  return labels[value] || value || '正常';
}
function adqBottleneckText(value) {
  const labels = {BALANCED:'均衡',WEEK_CONSTRAINED:'周额度受限',PHASE_CONSTRAINED:'阶段受限',RISK:'风险区',FORECAST_UNKNOWN:'需求预测不足，按普通调度运行',TAIL_DRAIN:'尾部消耗',CAPACITY_FAILURE:'容量不足'};
  return labels[value] || value || '未知';
}
function adqMetricPairs(adq) {
  const pool = adq.pool || {};
  const mode = adq.enabled ? (adq.using_fallback ? '等待容量校准，当前使用兼容路径' : 'ADQ 原子预留已启用') : '当前调度模式未启用 ADQ';
  return [
    ['状态', mode],
    ['FullWidth / EffectiveWidth', String(pool.FullWidth ?? 0) + ' / ' + adqNumber(pool.EffectiveWidth)],
    ['风险水位', '周 ' + adqNumber(pool.M_week) + ' · 5h ' + adqNumber(pool.M_5h) + ' · 阶段 ' + adqNumber(pool.M_phase)],
    ['系统瓶颈', adqBottleneckText(pool.bottleneck) + (pool.capacity_failure ? ' · 真实容量不足' : '')],
    ['需求估计', adqNumber(pool.current_demand_per_hour) + ' / 小时 · P95 ' + adqNumber(pool.forecast_demand_p95)],
    ['Reservation', String(adq.reservations_active ?? 0) + ' 个在途 · ' + String(adq.reservations_settling ?? 0) + ' 个待额度确认（5h ' + adqNumber(adq.settling_5h) + ' / 周 ' + adqNumber(adq.settling_weekly) + '）· ' + String(adq.reservation_collisions ?? 0) + ' 次冲突'],
    ['容量来源', '真实校准 ' + String(adq.calibrated_accounts ?? 0) + ' · 套餐先验 ' + String(adq.estimated_accounts ?? 0) + ' · 共 ' + String(adq.accounts_total ?? 0)],
    ['最近决策', adq.last_decision_auth_id ? adq.last_decision_auth_id + ' · ' + (adq.last_decision_reason || '已路由') : '尚无 ADQ 路由记录']
  ];
}
function renderADQ() {
  const metrics = $('adq-metrics');
  if (!metrics) return;
  const adq = state?.adq || {};
  const enabled = adq.enabled === true;
  const fallback = adq.using_fallback === true;
  const mode = $('adq-mode');
  mode.className = 'badge' + (enabled && !fallback ? ' good' : ' warning');
  mode.textContent = enabled ? (fallback ? '等待校准' : '已启用') : '兼容调度';
  $('adq-status-text').textContent = enabled ? (fallback ? (adq.fallback_reason || '等待每个账号完成真实容量校准。') : '并发请求使用原子 Reservation；会话仍保持粘性。') : '串行或传统模式沿用对应调度器，ADQ 仅在均衡并发模式接管。';
  metrics.replaceChildren();
  for (const [label, value] of adqMetricPairs(adq)) {
    const row = element('div'); row.append(element('dt','',label), element('dd','',value)); metrics.append(row);
  }
  const circuitBox = $('adq-circuits'); circuitBox.replaceChildren();
  const circuits = Object.entries(adq.provider_circuits || {});
  const active = circuits.filter(([, circuit]) => circuit?.active);
  circuitBox.hidden = circuits.length === 0;
  if (circuits.length) {
    circuitBox.append(element('strong','',active.length ? 'Provider 暂停账号' : 'Provider 电路记录'));
    for (const [authID, circuit] of circuits.sort((a,b)=>a[0].localeCompare(b[0]))) {
      const line = element('div','adq-circuit-line');
      line.append(element('span','account-id',authID), element('span','badge' + (circuit.active ? ' warning' : ' good'), adqProviderText(circuit.state)));
      if (circuit.active && timestamp(circuit.retry_at)) line.append(countdown(circuit.retry_at,'恢复探测 '));
      else if (circuit.retry_at) line.append(element('span','subtext','下次恢复探测 ' + dateText(circuit.retry_at)));
      circuitBox.append(line);
    }
  }
  const body = $('adq-accounts'); body.replaceChildren();
  const accounts = (state?.snapshots || []).map(account => ({account, metrics:account.adq})).filter(item=>item.metrics).sort((a,b)=>a.account.auth_id.localeCompare(b.account.auth_id));
  $('adq-account-details').hidden = accounts.length === 0;
  for (const {account,metrics:metric} of accounts) {
    const row = element('tr');
    const info = element('td'); info.append(element('div','account-id',account.auth_id),element('span','subtext',metric.state + ' · ' + (metric.reason || ''))); row.append(info);
    const sourceLabels={observed:'真实校准',observed_weekly:'周额度校准',observed_5h:'5h 额度校准',plan_prior:'套餐先验'};
    const capacity = element('td'); capacity.append(element('span','subtext','W '+adqNumber(metric.weekly_capacity)+' → '+adqNumber(metric.weekly_effective)),element('span','subtext','H '+adqNumber(metric.five_hour_capacity)+' → '+adqNumber(metric.five_hour_effective)),element('span','subtext','κ '+adqNumber(metric.kappa)+' · '+(sourceLabels[metric.capacity_source]||metric.capacity_source||'来源未知'))); if((metric.settling_5h||0)>0||(metric.settling_weekly||0)>0)capacity.append(element('span','subtext','待确认扣减：5h '+adqNumber(metric.settling_5h)+' · 周 '+adqNumber(metric.settling_weekly))); row.append(capacity);
    const phase = element('td'); phase.append(element('span','subtext','phase #'+String(metric.phase_bucket ?? '—')+' · '+(metric.phase_anchor_mode || 'auto')),element('span','subtext','缓存 '+(metric.cache_state || '未知')+' · 命中 '+adqPercent(metric.cache_hit_probability))); row.append(phase);
    const fill = element('td'); fill.append(element('span','subtext','当前 '+adqPercent(metric.p_fill_current)+' · 完整 '+adqPercent(metric.p_fill_full)),element('span','subtext','Q_lock P95 '+adqNumber(metric.q_lock_p95))); row.append(fill);
    const runway = element('td'); runway.append(element('span','subtext','Runway '+durationText(metric.runway_final_seconds)),element('span','subtext','Provider '+adqProviderText(metric.provider_state))); if(timestamp(metric.provider_retry_at)) runway.append(countdown(metric.provider_retry_at,'恢复探测 ')); row.append(runway);
    body.append(row);
  }
}
function pct(value) {
  return typeof value === 'number' && Number.isFinite(value) ? Math.max(0,Math.min(100,value)).toFixed(1).replace(/\.0$/,'') + '%' : '未知';
}
function banFor(account) {
  return (state.bans || []).find(b=>b.auth_id === account.auth_id || (account.auth_index && b.auth_id === account.auth_index));
}
function usable(account) { return availableQuota(account,state.quota_probe_on_demand) && !banFor(account); }
function feedback(message,kind='error') {
  clearTimeout(feedbackTimer);feedbackTimer=null;
  const node=$('feedback');
  node.textContent=message;node.dataset.kind=kind;node.hidden=!message;
  motion.feedback(node);
  if(message && kind==='success')feedbackTimer=setTimeout(()=>{
    node.hidden=true;node.textContent='';feedbackTimer=null;
  },3000);
}
async function api(path,options={}) {
  if(!key)throw new Error('请先连接当前 CPA。');
  const epoch=authEpoch,controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),10000);
  try {
    const response=await fetch(base+'/v0/management/plugins/codex-quota-scheduler'+path,{
      method:options.method||'GET',headers:{Authorization:'Bearer '+key,'Content-Type':'application/json'},
      body:options.body===undefined?undefined:JSON.stringify(options.body),cache:'no-store',redirect:'error',credentials:'omit',signal:controller.signal
    });
    if(epoch!==authEpoch)throw new Error('登录状态已变化，此次操作已停止。');
    if(response.status===401){forgetLogin();login('管理密钥已失效，请重新连接当前 CPA。');throw new Error('登录失效，请重新连接。');}
    if(response.status===403)throw new Error('CPA 拒绝此接口的访问（HTTP 403），请检查管理权限或访问限制。当前登录信息继续保留。');
    const result=await response.json().catch(()=>({}));
    if(!response.ok){
      const messages={invalid_settings:'设置未保存，请检查标记的参数。',cpa_v8_readonly_unsupported:'CPA v8 仅支持隔离只读诊断，此操作未执行。',invalid_management_url:'CPA 管理地址无效，此操作未执行。',auth_not_active:'账号当前不可用，请刷新后选择。',quota_not_fresh:'账号额度快照已过期，请等待下一轮查询。',auth_quarantined:'账号仍处于冷却或恢复探测中。',auth_not_eligible:'账号额度条件不满足切换要求。',state_persistence_failed:'状态未能写入磁盘，操作未完成。',generation_not_active:'调度器正在切换实例，请稍后再试。'};
      const error=new Error(messages[result.error]||'操作未完成（HTTP '+response.status+'），请检查 CPA 连接或配置。');
      if(result.error==='invalid_settings')error.fields=result.fields;
      if(result.error==='recovery_persistence_failed')error.message='内存状态已更新，但写入状态文件失败，重启后可能恢复旧记录。请检查“连接与高级”中的状态路径和服务器写入权限。';
      throw error;
    }
    return result;
  } catch(error) {
    if(error.name==='AbortError')throw new Error('请求超时。写操作不会自动重复提交，请重新读取核对结果。');
    if(error instanceof TypeError)throw new Error('无法连接 CPA，请检查网络后重试。');
    throw error;
  } finally {clearTimeout(timeout);}
}
async function showView(view) {
  if(!['overview','allocation','warmup','advanced'].includes(view))return;
  const changed=currentView!==view;
  currentView=view;
  document.querySelectorAll('[data-panel]').forEach(panel=>panel.hidden=panel.id!=='view-'+view);
  document.querySelectorAll('.view-nav [data-view]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.view===view)));
  if(changed)motion.view($('view-'+view));
  if(view!=='overview') {
    try {await editor.load();if(currentView===view)motion.rendered();}
    catch(error){$('settings-unavailable').hidden=false;feedback(error.message);}
  }
}
async function mutate(path,method,body,message) {
  if(operating||editor.isSaving())return;
  operating=true;const epoch=authEpoch;
  document.querySelectorAll('.runtime-action').forEach(button=>button.disabled=true);
  try {await api(path,{method,body});if(epoch===authEpoch){feedback(message,'success');await refresh(true);}}
  catch(error){if(epoch===authEpoch){feedback(error.message);await refresh(true);}}
  finally {operating=false;if(state)render();schedule();}
}
function action(label,fn,disabled=false) {
  const button=element('button','runtime-action compact',label);button.type='button';button.disabled=disabled||operating||editor.isSaving();button.addEventListener('click',fn);return button;
}
function confirmOperation(title,description,fn) {
  $('operation-title').textContent=title;$('operation-description').textContent=description;pendingOperation=fn;$('operation-dialog').showModal();
  motion.dialog($('operation-dialog'));
}
function quotaCell(window, weekly) {
  const cell = element('td', weekly ? 'weekly' : '');
  if (!window) { cell.append(element('span','subtext','尚无快照')); return cell; }
  cell.append(element('div','quota-value',pct(window.remaining_percent)));
  const bar = element('div','bar');
  const fill = element('div','bar-fill' + (window.remaining_percent < 15 ? ' low' : ''));
  fill.style.width = typeof window.remaining_percent === 'number' ? Math.max(0,Math.min(100,window.remaining_percent)) + '%' : '0%';
  bar.append(fill);
  cell.append(bar,element('div','subtext',resetText(window)));
  if(window.cycle_started && !window.placeholder_reset && timestamp(window.reset_at))cell.append(countdown(window.reset_at));
  if (window.limit_reached || !window.allowed) cell.append(element('div','subtext error','上游限制中'));
  return cell;
}
function disclosure(account, type, className) {
  const details=element('details',className);
  details.dataset.accountDisclosure=type;
  details.open=accountDisclosures.get(account.auth_id)?.has(type)===true;
  return details;
}
function disclosureChevron() {
  const chevron=element('span','account-chevron','⌄');
  chevron.setAttribute('aria-hidden','true');
  return chevron;
}
function resetCards(account) {
  const view=resetCreditView(account);
  const box=element('section','account-reset');
  box.setAttribute('aria-label','重置卡');
  const details=disclosure(account,'credits','account-reset-details');
  const summary=element('summary');
  const stat=(label,value,cached)=>{
    const node=element('span','reset-stat'+(value===null?' is-unknown':''));
    node.append(element('span','reset-stat-label',label),element('strong','',value===null?'待查询':String(value)));
    if(cached)node.append(element('span','reset-cache','缓存'));
    return node;
  };
  summary.append(element('span','reset-title','重置卡'),stat('官方次数',view.official,view.officialCached),stat('本套餐可用',view.supported,view.supportedCached));
  summary.title=resetCreditsText(account)+'；当前套餐可用数仅统计未过期且支持当前套餐的卡。展开查看完整到期明细。';
  const content=element('div','reset-detail-content');
  content.append(element('p','reset-detail-caption','到期时间 · GMT+8'+(view.listFresh?'':' · 缓存待核验')));
  const list=element('ol','reset-expiry-list');
  for(const credit of view.credits) {
    const item=element('li',credit.expired?'is-expired':'');
    const time=element('time','',credit.text);time.dateTime=credit.expiresAt;
    const state=credit.expired?'已过期':credit.supported===false?'本套餐不支持':credit.supported===true?'支持当前套餐':'套餐支持待确认';
    item.append(element('span','reset-credit-number','第 '+credit.ordinal+' 张'),time,element('span','reset-credit-state',state));
    list.append(item);
  }
  if(list.children.length)content.append(list);
  else content.append(element('p','subtext','尚无有效的卡片到期明细；未返回不等于没有重置卡。'));
  if(view.supportedCached)content.append(element('p','subtext','当前套餐可用数来自缓存，实际使用前会重新核验。'));
  content.append(element('p','subtext','本套餐可用只计入未过期且支持当前套餐的卡；使用时会重新核验。'));
  const expiry=element('span','reset-next-expiry');
  expiry.append(element('span','','最近到期 · GMT+8'));
  if(view.nextExpiry) {
    const time=element('time','',view.nextExpiryText+(view.listFresh?'':' · 缓存'));time.dateTime=view.nextExpiry;
    expiry.append(time);
  } else expiry.append(element('span','',view.credits.length?'暂无未过期的卡':'到期时间待查询'));
  const automatic=element('span','reset-auto');
  automatic.append(element('span','reset-auto-label','到期自动用卡'),element('strong','',view.automatic===null?'待确认':view.automatic?'开启':'关闭'));
  if(view.automatic)automatic.append(element('span','reset-auto-schedule','提前 '+view.autoBefore+' · '+view.automaticText));
  summary.append(expiry,automatic,disclosureChevron());
  details.append(summary,content);box.append(details);
  for(const line of view.notes)box.append(element('p','reset-note',line));
  return box;
}
function renderAccounts() {
  const body = $('accounts-body');
  const previous=new Map([...body.querySelectorAll('[data-account-row]')].map(row=>[row.dataset.authId,[...row.querySelectorAll('.bar-fill')].map(bar=>bar.style.width)]));
  for(const row of body.querySelectorAll('[data-account-row]')) {
    const disclosures=[...row.querySelectorAll('[data-account-disclosure][open]'),...row.nextElementSibling.querySelectorAll('[data-account-disclosure][open]')];
    accountDisclosures.set(row.dataset.authId,new Set(disclosures.map(details=>details.dataset.accountDisclosure)));
  }
  const focused=document.activeElement?.closest('#accounts-body [data-account-disclosure] > summary');
  const focusedAuth=focused?.closest('tr')?.dataset.authId,focusedType=focused?.parentElement?.dataset.accountDisclosure;
  body.replaceChildren();
  const search = $('search').value.toLowerCase().trim();
  const accounts = [...(state.snapshots || [])].sort(compareAccountPriorities);
  const visible = accounts.filter(a => [a.auth_id,plans[a.plan_prior]||a.plan_prior,a.upstream_plan_type].some(value=>String(value||'').toLowerCase().includes(search)));
  for (const account of visible) {
    const active = state.scheduler_mode==='serial' && account.auth_id === state.serial_active_auth_id;
    const row = element('tr', active ? 'is-active' : '');
    row.dataset.authId=account.auth_id;
    row.dataset.accountRow='';
    const info = element('td','account-info');
    const identity=disclosure(account,'identity','account-identity');
    const identitySummary=element('summary');
    identitySummary.title='展开账号识别与认证详情';
    identitySummary.append(element('span','account-id',account.auth_id),disclosureChevron());
    const meta = element('span','account-meta');
    const ban = banFor(account);
    if (active) meta.append(element('span','badge active','当前'));
    const banLabels = {cooldown:'冷却中',probe_ready:'待恢复探测',half_open:'恢复探测中',probation:'恢复观察中'};
    meta.append(element('span','badge' + (usable(account) ? ' good' : ' warning'),ban ? banLabels[ban.state] || '恢复观察中' : account.reason==='serial_threshold' ? '已达切号阈值' : !account.fresh ? (state.quota_probe_on_demand ? '缓存 · 调用时更新' : '待更新') : account.auth_health?.blocked ? '认证受阻' : account.eligible ? '可用' : '暂不可用'));
    const configuredPlan = plans[account.plan_prior] || account.plan_prior || '套餐未知';
    const upstreamPlan = upstreamPlans[account.upstream_plan_type] || account.upstream_plan_type;
    const automatic = ['cpa_usage','cpa_auth_files'].includes(account.plan_source);
    const planLabel = element('span','',account.plan_source==='default' && upstreamPlan ? upstreamPlan : configuredPlan);
    planLabel.title = account.upstream_plan_type ? '上游标签：'+account.upstream_plan_type+' · '+(account.upstream_plan_source==='cpa_usage'?'CPA 额度查询':'CPA 认证信息')+' · '+dateText(account.upstream_plan_observed_at) : '上游尚未返回可识别的套餐标签';
    meta.append(planLabel);
    const capacity = (account.five_hour_capacity_weight_prior || 1)+'x';
    const capacityLabel=element('span','account-capacity',capacity);capacityLabel.title='5h 容量参考倍率';meta.append(capacityLabel);
    identitySummary.append(meta);
    const planStatus = automatic ? '自动识别 · 容量参考 '+capacity : account.plan_source==='account_override' ? '手动覆盖 · 容量参考 '+capacity : '默认档位 '+configuredPlan+' · 容量参考 '+capacity;
    const identityContent=element('div','account-identity-content');
    identityContent.append(element('span','subtext',planStatus+(automatic&&!account.upstream_plan_fresh?' · 缓存识别':'')));
    if (upstreamPlan && !automatic) identityContent.append(element('span','subtext','上游：'+upstreamPlan+(account.upstream_plan_fresh?'':'（缓存已过期）')));
    identity.append(identitySummary,identityContent);info.append(identity);
    const priority=element('span','account-priority',quotaPriorityText(account));
    priority.title='新会话和换号按额度池、已确认重置时间排序；同一优先组内再按周预算分配。已有会话优先保留绑定，忙碌、认证和硬额度限制仍会影响实际选择。';
    info.append(priority);
    if(account.reset_credits_observed_at)identityContent.append(element('span','subtext','重置次数观测 '+dateText(account.reset_credits_observed_at)));
    if (ban) info.append(element('span','subtext','冷却到期 ' + dateText(ban.reset_at)));
    const pollError=state.quota_polls?.[account.auth_id]?.Error || '';
    if(pollError) info.append(element('span','subtext error',/401|403/.test(pollError)?'额度查询认证被上游拒绝，请检查凭据':'额度查询暂不可达，当前余量来自缓存；网络失败不代表额度耗尽'));
    if (account.auth_health) {
      const health=account.auth_health;
      const labels={expiry_conflict:'过期标记冲突 · 等待两次认证确认',token_expired:'凭据已过期 · 需要重新登录或更新',repaired:'已自动恢复过期标记',repair_disabled:'过期标记冲突 · 自动恢复已关闭',verification_failed:'认证验证失败或上游连接异常',credential_changed:'认证文件发生变化 · 等待重新验证',repair_deferred:'等待账号恢复后验证',repair_failed:'恢复未确认 · 稍后重新检查',repeated_expiry:'过期标记再次被写回 · 暂停重复修复',host_unavailable:'CPA 认证检查暂不可用',checked:'未发现过期阻断'};
      (health.reason==='checked'?identityContent:info).append(element('span','subtext'+(health.blocked?' error':''),labels[health.reason]||health.reason));
      if(timestamp(health.repaired_at)) identityContent.append(element('span','subtext','最近自动恢复 '+dateText(health.repaired_at)));
    }
    if (account.reason && account.reason!=='eligible' && !account.auth_health?.blocked) {
      const labels={not_allowed:'上游暂不可用',limit_reached:'额度已耗尽',serial_threshold:'达到设定阈值',quota_unknown:'等待额度确认'};
      info.append(element('span','subtext',labels[account.reason]||account.reason));
    }
    const fiveWindow=account.windows?.find(w => w.window === '5h');
    const fiveCell=quotaCell(fiveWindow,false);
    if(!fiveWindow){
      const confirmed=account.five_hour_limit_status==='not_reported';
      const placeholder=element('div','quota-unreported');
      placeholder.append(element('span','quota-value','—'),element('strong','',confirmed?'仅周限':'待确认'),element('span','subtext',confirmed?'官方当前未报告 5h 限额':'缺少完整有效观测，不能推断无限额度'));
      fiveCell.replaceChildren(placeholder);
    }
    warmupWait(account,fiveCell);
    row.append(info,fiveCell,quotaCell(account.windows?.find(w => w.window === 'weekly'),true));
    const budget = element('td');
    const minuteRate = weeklyBudgetPercentPerMinute(account);
    const amount = element('strong','',formatWeeklyBudgetRate(minuteRate));
    if(minuteRate !== null) amount.title='本凭据周余量 ÷ 距重置分钟数 × 1440；按分钟精度计算，显示为日均预算。不足一分钟按一分钟计算。';
    budget.append(amount,element('span','subtext',minuteRate !== null ? (account.fresh ? '截至下次周重置 · 分钟精度' : '缓存估算 · 分钟精度') : '缺少有效周窗口或重置时间'));
    row.append(budget);
    const balanced=state.balanced_accounts?.[account.auth_id];
    if(state.scheduler_mode==='balanced')budget.append(element('span','subtext','已分配 '+(balanced?.picks||0)+' 次 · 在途估计 '+(balanced?.pending_estimate||0)));
    const concurrency=(state.concurrency?.credentials || state.concurrency?.accounts)?.[account.auth_id];
    const execution=element('td','execution-cell');
    if(concurrency) {
      execution.append(element('strong','execution-value',concurrency.active+' / '+(state.concurrency.enabled ? concurrency.limit : '不限')));
      const meter=element('div','bar'),fill=element('div','bar-fill'+(concurrency.at_limit?' saturated':''));
      fill.style.width=state.concurrency.enabled?Math.min(100,100*concurrency.active/Math.max(1,concurrency.limit))+'%':'0%';meter.append(fill);
      execution.append(meter,element('span','badge'+(concurrency.at_limit?' warning':' good'),concurrency.at_limit?'满载':concurrency.active?'运行中':'空闲'));
      if(concurrency.waiting)execution.append(element('span','subtext warning',concurrency.waiting+' 个请求等待 · 最久 '+Math.floor(concurrency.oldest_wait_seconds || 0)+' 秒'));
      if(concurrency.warmup)execution.append(element('span','subtext','其中预热 '+concurrency.warmup));
    } else execution.append(element('span','subtext','等待生命周期信号'));
    row.append(execution);
    const poll = state.quota_polls?.[account.auth_id] || state.quota_polls?.[account.auth_index];
    const observed = (account.windows || []).map(w=>w.observed_at).filter(v=>timestamp(v)).sort().at(-1);
    const freshness = element('td');
    freshness.append(element('span','',age(observed)),element('span','subtext',dateText(observed)));
    if (poll?.Error) freshness.append(element('span','subtext error',poll.Error));
    if (poll?.Error && timestamp(poll.NextAt)) freshness.append(element('span','subtext','下次查询 ' + dateText(poll.NextAt)));
    row.append(freshness);
    const operations=element('td','account-actions');
    if(state.scheduler_mode==='serial')operations.append(action(active&&state.serial_manual_selection?'已指定':'设为当前',()=>mutate('/serial-active','PUT',{auth_id:account.auth_id},'已指定当前账号；后续新请求按此选择调度。'),!usable(account)||(active&&state.serial_manual_selection)));
    if(ban)operations.append(action('解除冷却',()=>confirmOperation('解除此账号的冷却','将清除插件本地隔离和 CPA 运行时冷却，但不会重置上游额度。请确认已使用重置卡或账号已恢复。',()=>mutate('/unban','POST',{auth_id:account.auth_id},'已清除 CPA 运行时冷却，并安排立即额度探测。'))));
    operations.append(action('设置套餐',async()=>{await showView('allocation');$('account-plans')?.scrollIntoView({block:'center'});}));
    row.append(operations);
    const detailsRow=element('tr','account-detail-row'+(active?' is-active':''));
    detailsRow.dataset.authId=account.auth_id;
    const detailsCell=element('td');detailsCell.colSpan=7;detailsCell.append(resetCards(account));detailsRow.append(detailsCell);
    body.append(row,detailsRow);
  }
  if(focusedAuth&&focusedType) {
    const rows=[...body.children].filter(node=>node.dataset.authId===focusedAuth);
    const details=rows.flatMap(row=>[...row.querySelectorAll('[data-account-disclosure]')]).find(node=>node.dataset.accountDisclosure===focusedType);
    details?.querySelector('summary')?.focus({preventScroll:true});
  }
  for(const authId of accountDisclosures.keys())if(!accounts.some(account=>account.auth_id===authId))accountDisclosures.delete(authId);
  motion.rows(body,previous);
  $('empty').hidden = visible.length > 0;
  $('empty').textContent = accounts.length ? '没有匹配的账号。' : '尚无额度快照。请在“连接与高级”检查 CPA 管理连接，并确认认证文件已启用。';
}
function renderConcurrency() {
  const view=concurrencyView(state,(state.snapshots || []).filter(usable).map(a=>a.auth_id));
  $('concurrency-title').textContent=view.title;
  $('concurrency-health').className='badge '+(view.tone==='good'?'good':view.tone==='warning'?'warning':'');
  $('concurrency-health').textContent=view.enabled?'按凭据保护':'保护已关闭';
  $('concurrency-panel').dataset.tone=view.tone;
  $('concurrency-active').textContent=view.active;
  $('concurrency-capacity').textContent=view.capacity===null?'当前不显示受保护容量':view.known+' 个已知凭据 · '+view.capacity+' 个总槽位';
  $('concurrency-waiting').textContent=view.waiting;
  $('concurrency-free').textContent=view.free===null?'—':view.free;
  $('concurrency-limit').textContent=view.enabled?view.max:'不限';
  $('concurrency-wait').textContent=view.wait+' 秒';
  $('concurrency-description').textContent=view.description;
  $('concurrency-queue-note').textContent=view.policy+'。请求结束立即释放；长流不会按时间强制释放。'+(view.poolWaiting?'其中 '+view.poolWaiting+' 个请求等待候选池空位。':'')+' 面板刷新读取缓存，不探测上游。';
  $('concurrency-rejected').textContent=view.rejected+' 次累计';
  const events=$('concurrency-events');events.replaceChildren();
  if(!view.events.length)events.append(element('li','empty','暂无拒绝记录。'));
  for(const record of view.events.slice(0,8)) {
    const item=element('li','rejection-event');
    item.append(element('time','subtext',dateText(record.at)),element('strong','',waitReasons[record.reason] || '并发准入未通过'));
    const info=element('p','',record.code==='account_concurrency_busy'?'排队超时 · 已等待 '+Number(record.waited_seconds || 0).toFixed(1)+' 秒':'生命周期关联未确认');
    if(record.auth_id)info.append(element('span','subtext account-id',record.auth_id));
    item.append(info);events.append(item);
  }
}
async function focusAllocation(name) {
  await showView('allocation');
  const control=$('setting-'+name);control?.scrollIntoView({block:'center',behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth'});control?.focus({preventScroll:true});
}
function renderPoolWeekly() {
  for(const [kind,prefix,pool] of [['weekly','pool-weekly',state.pool_weekly],['5h','pool-5h',state.pool_5h]]) {
    const view=poolWindowView(pool,kind),progress=$(prefix+'-progress');
    $(prefix+'-percent').textContent=view.text;$(prefix+'-percent').classList.toggle('quota-range',!view.complete);
    $(prefix+'-used').textContent=view.used;$(prefix+'-detail').textContent=view.detail;
    $(prefix+'-fill').style.width=view.fill+'%';progress.classList.toggle('incomplete',!view.complete);
    $(kind==='weekly'?'pool-lens-ring':'pool-5h-ring').setAttribute('stroke-dasharray',view.fill+' 100');
    for(const key of ['balance','total','coverage','quality','scope','caption'])$(prefix+'-'+key).textContent=view[key];
    $(prefix+'-reset').textContent=view.nextReset?dateText(view.nextReset):'等待确认';
    progress.setAttribute('aria-valuetext',view.text+(kind==='5h'?'；'+view.scope:''));
    if(view.complete)progress.setAttribute('aria-valuenow',String(view.fill));else progress.removeAttribute('aria-valuenow');
  }
}
function renderPolicy() {
  const policy = $('policy'); policy.replaceChildren();
  const noReserve = state.serial_5h_handoff_mode === '429_only';
  const modes = {balanced:'均衡并发 · 会话粘性',serial:'串行调度',legacy:'传统调度',shadow:'观察模式',enforce:'强制调度'};
  const hold = String(state.serial_weekly_rebalance_min_hold || '').replace(/([hm])0s$/,'$1').replace(/(\d+)h/g,'$1 小时 ').replace(/(\d+)m/g,'$1 分钟 ').replace(/(\d+)s/g,'$1 秒').trim();
  const pairs = [
    ['调度模式',modes[state.scheduler_mode] || state.scheduler_mode],
    ['新会话优先级',(state.window_order||['5h','weekly','monthly']).join(' → ')+'；同池越早重置越优先'],
    ['额度自动续行',continuitySummary(state.continuity)],
    ...(state.continuity?.last_checked_at ? [['续行检查时间',dateText(state.continuity.last_checked_at)]] : []),
    ...(state.continuity?.last_action==='wait' ? [['最近建议等待',Math.ceil(Number(state.continuity.last_wait_ms || 0)/1000)+' 秒 · 实际排队由 CPA 管理']] : []),
    ['每凭据并发',state.concurrency?.enabled ? '上限 '+(state.concurrency.max_per_credential ?? state.concurrency.max_per_account)+' · 全池在途 '+state.concurrency.active+' · 等待 '+state.concurrency.waiting+(state.concurrency.lifecycle_observed ? '' : ' · 等待 CPA 生命周期信号') : '已关闭'],
    ['同组分配策略',state.scheduler_mode==='balanced'?`${weeklyAllocationLabel(state.serial_allocation_policy)}分配，保留会话粘性`:weeklyAllocationLabel(state.serial_allocation_policy)],
    ['5h 切换',noReserve ? '额度用尽 / 上游限额时切换' : state.serial_5h_handoff_mode==='custom_threshold' ? '已用达到 '+pct(state.serial_5h_switch_percent)+' 时换号' : state.serial_5h_handoff_mode==='reserve_aware' ? '按设定预留余量换号' : '沿用通用阈值'],
    ['5h 预留',noReserve ? '0%（不提前预留）' : pct(state.reserve_5h_percent)],
    [state.scheduler_mode==='balanced'?'并发分配':'主动再平衡最短持有',state.scheduler_mode==='balanced'?'同一会话保持账号，各会话可并发':hold],
    ...(state.scheduler_mode==='balanced' ? [
      ['会话绑定',state.sticky_seconds>0 ? (state.balanced_sticky_bindings||0)+' 个 · 空闲 '+state.sticky_seconds+' 秒后到期' : '已关闭'],
      ['绑定命中 / 不可用换号',(state.balanced_session_hits||0)+' / '+(state.balanced_session_switches||0)],
      ...(state.scheduler_mode==='balanced' ? [['缺少会话标识请求',(state.balanced_unkeyed_requests||0)+' 次 · 无标识时按单次请求分配']] : [['最近切换',dateText(state.serial_last_switch_at)]])
    ] : [['最近切换',dateText(state.serial_last_switch_at)]])
  ];
  for (const [label,value] of pairs) {
    const row = element('div'); row.append(element('dt','',label),element('dd','',value || '—')); policy.append(row);
  }
}
function renderWarmups() {
  renderFiveHourWarmups();
  $('warmup-enabled').textContent = state.warmup_enabled ? '已启用' : '已关闭';
  $('warmup-description').textContent = (state.warmup_enabled ? '一次调用可共同启动周与 5h；同一调用合并展示。' : '当前不发起预热请求。') + '记录保留最近 7 天、最多 256 次；额度重置后仍可查看，重试继续受冷却和预算限制。';
  const list = $('warmups'); list.replaceChildren();
  const records=warmupRecords(state);
  for (const warmup of records) {
    const item = element('li');
    const line = element('div','warmup-line');
    const outcomeLabel = warmup.state==='failed' && warmup.dispatch_state==='not_sent' ? '未发送 · 等待重试' : warmup.state==='failed' && warmup.dispatch_state==='uncertain' ? '结果未知 · 暂停重复请求' : warmupStates[warmup.state] || warmup.state;
    line.append(element('span','warmup-id',warmup.auth_id + ' · ' + warmup.covered_windows.join(' + ')),element('span','badge' + (warmup.blocked ? ' warning' : ''),outcomeLabel));
    item.append(line,element('div','subtext','记录于 ' + dateText(warmup.outcome_at || warmup.activated_at || warmup.completed_at || warmup.attempted_at)));
    if (timestamp(warmup.suppress_until)) item.append(countdown(warmup.suppress_until,'重新校验倒计时 '));
    if (timestamp(warmup.suppress_until)) item.append(element('div','subtext',(warmup.dispatch_state==='not_sent'?'最早重试时间 ':'抑制重复预热至 ') + dateText(warmup.suppress_until)));
    if (warmup.error) {
      const errors={auth_binding_stale:'CPA 中的账号当前不可用，请求尚未发送。',auth_binding_changed:'CPA 账号绑定已变更，等待最新额度确认。',cpa_inventory_unavailable:'CPA 账号列表暂时不可用，请求尚未发送。',management_key_unavailable:'无法读取 CPA 管理密钥，请求尚未发送。',timeout:'请求超时，等待确认是否已执行。',warmup_failed:'旧版未保存具体原因，需核对 CPA 日志。'};
      item.append(element('div','subtext error',errors[warmup.error]||warmup.error));
    }
    if(warmup.current&&warmup.blocked)item.append(action('允许再次重试',()=>mutate('/warmup-retry','POST',{auth_id:warmup.auth_id},'已解除预热重试阻止；仍遵循冷却、间隔和每日预算。')));
    else if(warmup.current&&warmup.error)item.append(action('重新安排预热',()=>confirmOperation('重新安排此账号的预热','仅在确认上次请求未执行或原因已修复后继续。仍遵循账号冷却、最小间隔和每日预算。',()=>mutate('/warmup-retry','POST',{auth_id:warmup.auth_id},'已重新安排；下一轮先检查周期是否已激活。'))));
    list.append(item);
  }
  if (!list.children.length) list.append(element('li','subtext','暂无预热记录'));
  $('retry-all').disabled=operating||editor.isSaving()||!(state.warmups||[]).some(w=>w.blocked);
}
function renderFiveHourWarmups() {
  const list=$('five-hour-warmup-accounts');list.replaceChildren();
  const now=Date.now(),enabled=state.warmup_enabled;
  $('five-hour-warmup-mode').textContent=enabled?'自动尽量错峰 · 请求优先':'自动启动已关闭';
  const accounts=(state.snapshots||[]).filter(a=>(a.windows||[]).some(w=>w.window==='5h'));
  let active=0,waiting=0;
  for(const account of accounts) {
    const five=account.windows.find(w=>w.window==='5h'),phase=account.five_hour_phase||{};
    const planned=timestamp(phase.activate_not_before),isFuture=planned&&planned.getTime()>now;
    const picked=Date.parse(state.balanced_accounts?.[account.auth_id]?.last_picked||'');
    const busy=(state.concurrency?.credentials?.[account.auth_id]?.active||0)>0||state.balanced_accounts?.[account.auth_id]?.pending_estimate>0||now-picked<60000;
    let label;
    if(five.cycle_started){active++;label='本轮已启动';}
    else if(!enabled)label='后台 5h 预热已关闭';
    else if(!account.eligible)label='暂不预热：'+({serial_threshold:'达到已设交接阈值',limit_reached:'额度已耗尽',not_allowed:'官方限制'}[account.reason]||account.reason||'等待额度确认');
    else if(busy)label='本账号近期有调用，等待执行或额度确认';
    else if(!account.fresh)label='等待新额度观测';
    else if(phase.anchor_mode==='FIXED_PROVIDER_WINDOW')label='官方固定周期 · 正常预热';
    else if(isFuture){waiting++;label='等待错峰时间';}
    else if(planned)label='已到计划时间 · 等待预热检查';
    else label='等待预热安排 · 周/月额度优先';
    const item=element('li'),line=element('div','warmup-line');
    line.append(element('span','warmup-id',account.auth_id),element('span','badge',label));item.append(line);
    if(five.cycle_started)item.append(element('div','subtext','官方本轮重置：'+dateText(five.reset_at)));
    else if(enabled&&planned){
      item.append(element('div','subtext','本地预热计划：'+dateText(phase.activate_not_before)));
      if(isFuture)item.append(countdown(phase.activate_not_before,'距离预热 '));
      else item.append(element('div','subtext','错过时间不取消预热；额度、同账号占用和发送间隔仍需满足。'));
    }
    const record=fiveHourWarmupRecord(account.auth_id);
    if(record)item.append(element('div','subtext','最近 5h 预热：'+dateText(record.outcome_at||record.attempted_at)+' · '+(warmupStates[record.state]||record.state)));
    list.append(item);
  }
  $('five-hour-warmup-summary').textContent=accounts.length+' 个有 5h 限制的账号 · 已启动 '+active+' · 未启动 '+(accounts.length-active)+' · 等待错峰 '+waiting;
  if(!accounts.length)list.append(element('li','subtext','当前没有已确认的 5h 限额账号；周/月预热继续独立工作。'));
}
function fiveHourWarmupRecord(id) {return warmupRecords(state).find(record=>record.auth_id===id&&record.covered_windows.includes('5h'));}
function renderQuotaEpoch() {
  const epoch=state.quota_epoch||{}, badge=$('epoch-badge'), description=$('epoch-description'), metrics=$('epoch-metrics'), accounts=$('epoch-accounts');
  if(!badge||!description||!metrics||!accounts)return;
  metrics.replaceChildren();accounts.replaceChildren();
  const total=epoch.accounts?.length||epoch.sweep_targets||0;
  if(epoch.sweep_active){
    badge.className='badge warning';badge.textContent='重置确认中';
    description.textContent='正在对账号做一次强制额度复核；达到 quorum 后创建新周期，随后按账号幂等预热。';
  }else if((epoch.pending||0)>0){
    badge.className='badge warning';badge.textContent='预热推进中';
    description.textContent='新最大周期已经确认。真实调用优先计为自然激活，其余账号按全局最小间隔逐个预热。';
  }else if(epoch.id){
    badge.className='badge good';badge.textContent='本轮已覆盖';
    description.textContent='本轮账号均已自然激活、自动预热或明确阻止；成功账号不会在同一 epoch 重复预热。';
  }else{
    badge.className='badge';badge.textContent='等待确认';
    description.textContent='尚未形成最大周期 epoch；启动后会先读取全部 CPA 账号的原生额度。';
  }
  const pairs=[
    ['Epoch',epoch.id||'尚未确认'],
    ['确认时间',dateText(epoch.confirmed_at)],
    ['重置锚点',dateText(epoch.reset_at)],
    ['复核轮次',String(epoch.sweep_round||0)+' / '+String(epoch.sweep_max_rounds||0)],
    ['Sweep quorum',String(epoch.sweep_evidence||0)+' / '+String(epoch.sweep_required||0)+' · 已观测 '+String(epoch.sweep_observed||0)+' / '+String(epoch.sweep_targets||0)],
    ['账号覆盖','等待 '+String(epoch.pending||0)+' · 自然 '+String(epoch.natural||0)+' · 自动 '+String(epoch.warmed||0)+' · 阻止 '+String(epoch.blocked||0)+' / '+String(total)]
  ];
  for(const [label,value] of pairs){const row=element('div');row.append(element('dt','',label),element('dd','',value));metrics.append(row);}
  if(epoch.sweep_active&&timestamp(epoch.sweep_deadline))accounts.append(countdown(epoch.sweep_deadline,'本轮复核窗口 '));
  if(epoch.sweep_active&&timestamp(epoch.sweep_next_round_at))accounts.append(countdown(epoch.sweep_next_round_at,'下一轮复核 '));
  for(const account of epoch.accounts||[]){
    const item=element('li'),line=element('div','warmup-line'),label=epochAccountStates[account.state]||account.state||'未知';
    line.append(element('span','warmup-id',account.auth_id),element('span','badge'+(account.state==='blocked'?' warning':account.state==='pending'?'':' good'),label));
    item.append(line);
    if(account.observed_at)item.append(element('div','subtext','额度观测 '+dateText(account.observed_at)));
    if(account.last_usage_at)item.append(element('div','subtext','最近真实调用 '+dateText(account.last_usage_at)));
    if(account.last_warm_at)item.append(element('div','subtext','本轮自动预热 '+dateText(account.last_warm_at)));
    if(account.error)item.append(element('div','subtext error',account.error));
    accounts.append(item);
  }
  if(!accounts.children.length)accounts.append(element('li','subtext','等待账号额度复核'));
}
function renderBans() {
  const list=$('bans-list');list.replaceChildren();
  const recovery=state.accountRecovery;
  const accounts=Array.isArray(recovery?.accounts)?recovery.accounts:(state.bans||[]).map(plugin=>({auth_id:plugin.auth_id,plugin,can_clear:plugin.state!=='half_open'}));
  const labels={cooldown:'冷却中',probe_ready:'等待恢复探测',half_open:'正在探测恢复',awaiting_quota:'等待上游额度确认'};
  const reasons={quota:'额度限制',credential_quota:'额度限制',transient_rate_limit:'临时限流',unauthorized:'认证异常',payment_required:'需要检查套餐',model_not_supported:'模型不可用',cloudflare_challenge:'上游验证'};
  const windows={'5h':'5h 额度',weekly:'周额度',monthly:'月额度'};
  const retryAt=value=>timestamp(value)?' · 最早重试 '+dateText(value):'';
  for(const account of accounts) {
    const item=element('li'),line=element('div','warmup-line');
    line.append(element('span','warmup-id',account.auth_id));
    if(account.can_clear){
      const button=action('解除冷却',()=>confirmOperation('解除此账号的冷却','确认上游额度已恢复后，清除此凭证在 CPA 和插件中的冷却。',()=>mutate('/unban','POST',{auth_id:account.auth_id},'已解除此凭证的冷却，并安排重新查询额度。')));
      button.setAttribute('aria-label','解除冷却：'+account.auth_id);
      line.append(button);
    }
    item.append(line);
    const plugin=account.plugin;
    if(plugin)item.append(element('p','subtext','插件 · '+(labels[plugin.state]||'等待恢复')+(plugin.state==='cooldown'?retryAt(plugin.reset_at):'')));
    if(account.guard)item.append(element('p','subtext',(labels[account.guard]||'等待恢复')+(account.guard==='awaiting_quota'&&timestamp(account.guard_until)?' · 预计重置 '+dateText(account.guard_until):retryAt(account.guard_until))));
    for(const window of account.quota||[]){
      const name=windows[window.class]||'额度';
      let detail;
      switch(window.state){
        case 'awaiting_quota':
          detail=name+' · 已到重置时间，等待上游复核';
          break;
        case 'restricted':
          detail='上游限制中 · 额度窗口待确认';
          break;
        default:
          detail=name+'已耗尽'+(timestamp(window.reset_at)?' · 预计重置 '+dateText(window.reset_at):' · 重置时间待确认');
      }
      if(timestamp(window.observed_at))detail+=' · '+(window.cached?'缓存观测 ':'上次观测 ')+dateText(window.observed_at);
      item.append(element('p','subtext',detail));
    }
    for(const entry of account.cpa||[]){
      const scope=entry.scope==='model'&&entry.model_key?'CPA 模型 '+entry.model_key:entry.scope==='credential'?'CPA 凭证':'CPA 范围待确认';
      item.append(element('p','subtext',scope+' · '+(reasons[entry.reason]||'冷却中')+retryAt(entry.retry_at)));
    }
    if(account.cpa_unavailable&&!account.cpa?.length)item.append(element('p','subtext','CPA 暂不可用 · 冷却详情待确认'));
    list.append(item);
  }
  if(!accounts.length)list.append(element('li','subtext',recovery?.native_status==='current'?'没有正在冷却或等待恢复的账号':'暂无已知恢复记录。'));
  if(recovery?.native_status!=='current')list.append(element('li','subtext','CPA 冷却详情尚未取得或已过期，列表可能不完整。'));
  $('unban-all').disabled=operating||editor.isSaving()||!(recovery?.can_clear_local??accounts.some(account=>account.can_clear));
}
function render() {
  const accounts = state.snapshots || [];
  $('content').hidden = false; $('login').hidden = true;
  const balanced=state.scheduler_mode==='balanced';
  $('active-account').textContent = balanced?'多账号按会话承接请求':state.serial_active_auth_id || '等待首个请求选择账号';
  $('selection-mode').textContent = balanced?'均衡并发 · 会话粘性':state.serial_manual_selection ? '手动指定' : '自动调配';
  $('auto-select').hidden=balanced||!state.serial_manual_selection;
  $('auto-select').disabled=operating||editor.isSaving();
  $('active-detail').textContent = state.serial_active_auth_id ? '选中于 ' + dateText(state.serial_selected_at) + (state.serial_last_switch_reason ? ' · ' + (reasons[state.serial_last_switch_reason] || state.serial_last_switch_reason) : '') : '额度查询继续运行，收到请求后按可用额度选择。';
  if(state.scheduler_mode==='serial')$('active-detail').textContent+=' · 已绑定会话优先保留原凭据；此选择供新请求参考。';
  if(balanced)$('active-detail').textContent='新会话按可用预算均衡分配；同一会话续聊、工具调用和并发请求保持账号，达到设定阈值或账号不可用时才换号。切换后继续绑定替换账号。';
  $('eligible-count').replaceChildren(document.createTextNode(String(accounts.filter(usable).length)),element('small','', ' / ' + accounts.length));
  $('switch-count').textContent = String(state.serial_switches ?? 0);
  $('cooldown-count').textContent = String(state.quarantine?.cooldown ?? 0);
  const observed = (state.snapshots || []).flatMap(a=>a.windows || []).map(w=>w.observed_at).filter(v=>timestamp(v)).sort().at(-1);
  $('updated-at').textContent = '最近额度观测 ' + dateText(observed) + ' · ' + String(state.fresh_snapshots ?? 0) + ' 个新鲜快照' + (state.quota_probe_on_demand ? ' · 按需探测，空闲读取缓存' : ' · 周期探测');
  renderAccounts(); renderConcurrency(); renderPoolWeekly(); renderPolicy(); renderADQ(); renderQuotaEpoch(); renderWarmups();renderBans();
  editor.setAccounts([...new Set([...accounts.map(a=>a.auth_id),...(state.pool_5h?.inventory_auth_ids||[])])]);
  motion.rendered();
}
function notice(message) { $('notice').textContent = message; $('notice').hidden = !message; }
function login(message) {
  authEpoch++; key = ''; state = null; manual = false;
  accountDisclosures.clear();
  editor.reset();feedback('');$('operation-dialog').close();pendingOperation=null;$('bans-list').replaceChildren();
  $('accounts-body').replaceChildren(); $('warmups').replaceChildren();
  $('epoch-metrics')?.replaceChildren(); $('epoch-accounts')?.replaceChildren();
  $('adq-metrics')?.replaceChildren(); $('adq-circuits')?.replaceChildren(); $('adq-accounts')?.replaceChildren();
  $('active-account').textContent = ''; $('content').hidden = true; $('login').hidden = false;
  showView('overview');
  $('connection').textContent = '等待登录'; $('connection').dataset.state = '';
  notice(message); clearTimeout(timer);
}
function schedule() {
  clearTimeout(timer);
  if (key && $('auto-refresh').checked && !document.hidden) timer = setTimeout(refresh, Math.min(120000,15000 * 2 ** failures));
}
async function refresh(force=false) {
  if (busy || document.hidden || (force!==true && (operating||editor.isSaving()))) return;
  clearTimeout(timer);
  if (!manual) {
    storedKey = readStoredKey(); key = storedKey;
    if (!key) { login(''); return; }
  }
  if (!key) { login(''); return; }
  const epoch = authEpoch;
  busy = true; $('refresh').disabled = true;
  const controller = new AbortController();
  const timeout = setTimeout(()=>controller.abort(),10000);
  try {
    const options = {headers:{Authorization:'Bearer ' + key},cache:'no-store',redirect:'error',credentials:'omit',signal:controller.signal};
    const [response,bansResponse] = await Promise.all([fetch(endpoint,options),fetch(bansEndpoint,options)]);
    if (epoch !== authEpoch) return;
    if ([response.status,bansResponse.status].some(status=>status === 401)) { forgetLogin();login('管理密钥已失效，请重新连接当前 CPA。'); return; }
    if ([response.status,bansResponse.status].some(status=>status === 403)) throw new Error('CPA 拒绝访问（HTTP 403），请检查管理权限或访问限制；当前登录信息继续保留。');
    if (!response.ok) throw new Error('额度接口返回 HTTP ' + response.status + '。请检查 CPA 插件是否已启用。');
    if (!bansResponse.ok) throw new Error('冷却状态接口返回 HTTP ' + bansResponse.status + '。请检查 CPA 插件是否已启用。');
    const [result,bansResult] = await Promise.all([response.json(),bansResponse.json()]);
    if (epoch !== authEpoch) return;
    if (typeof result.enabled !== 'boolean' || (result.snapshots != null && !Array.isArray(result.snapshots)) || !Array.isArray(bansResult.bans)) throw new Error('额度接口返回格式不匹配，请检查当前 CPA 的插件版本。');
    result.bans = bansResult.bans;
    result.accountRecovery = bansResult.recovery;
    state = result; failures = 0; render();
    if(pendingRemember) {
      pendingRemember=false;
      let saved=false;try {saved=rememberPanelKey(localStorage,base,location.host,navigator.userAgent,key);} catch { /* Browsing storage may be blocked. */ }
      if(!saved)feedback('当前浏览器无法保存登录状态；本页连接继续有效。','error');
      storedKey=readStoredKey();
    }
    $('connection').textContent = '已连接 CPA'; $('connection').dataset.state = 'ok';
    $('last-read').textContent = '面板更新 ' + new Date().toLocaleTimeString('zh-CN');
    const warnings = [];
    if (!state.enabled) warnings.push('调度器已关闭。');
    if (state.cpa_management_mode === 'v8_readonly_diagnostic') {
      const d=state.cpa_inventory_diagnostic;
      const result=d?.status==='ok' ? `清单读取成功（${d.count} 条元数据）。` : `清单诊断：${d?.status||'pending'}。`;
      warnings.push('CPA v8 隔离只读诊断：'+result+' 调度、额度刷新、预热及凭据写入未通过兼容验证，不可用于生产。401、403、404、429 后仅在重新配置时复查。');
    } else if (state.cpa_management_mode === 'invalid_management_url') {
      warnings.push('CPA 管理地址无效，调度和管理操作均未执行。');
    } else {
      if (state.generation_managed && !state.generation_active) warnings.push('当前插件实例未取得运行权，请检查 CPA 插件加载状态。');
      if ((state.quota_refresh_targets ?? 0) === 0 && (state.snapshots?.length ?? 0) === 0) warnings.push('CPA 当前返回 0 个 Codex 认证账号；没有账号可分配或预热。');
      if (state.last_error || state.quota_refresh_error) warnings.push('额度查询异常：' + (state.quota_refresh_error || state.last_error));
    }
    notice(warnings.join(' '));
  } catch (error) {
    if (epoch !== authEpoch) return;
    failures = Math.min(failures + 1,3);
    $('connection').textContent = '连接异常'; $('connection').dataset.state = '';
    notice((error.name === 'AbortError' ? '读取超时，请检查 CPA 连接。' : error instanceof TypeError ? '无法读取额度，请检查网络与 CPA 服务。' : error.message) + (state ? ' 下方保留上次快照，数据尚未更新。' : ''));
  } finally { clearTimeout(timeout); busy = false; $('refresh').disabled = false; schedule(); }
}
function syncTheme() {
  document.documentElement.dataset.embedded=String(parent!==window);
  let theme = '';
  try { if (parent !== window) theme = parent.document.documentElement.getAttribute('data-theme'); } catch { /* A remote panel cannot supply a theme. */ }
  if (!theme) {
    try { const raw = decodeStored(localStorage.getItem('cli-proxy-theme'),location.host,navigator.userAgent); theme = raw?.state?.theme || raw?.theme; } catch { /* Storage is optional. */ }
  }
  try {theme=localStorage.getItem('codex-quota-theme')||theme;}catch { /* Theme preferences are optional. */ }
  document.documentElement.dataset.theme = theme === 'dark' || ((!theme || theme === 'system' || theme === 'auto') && matchMedia('(prefers-color-scheme: dark)').matches) ? 'dark' : 'white';
  const dark=document.documentElement.dataset.theme==='dark';
  $('theme-toggle').setAttribute('aria-label',dark?'切换浅色配色':'切换深色配色');
  $('theme-toggle').title=dark?'切换浅色配色':'切换深色配色';
}
$('theme-toggle').addEventListener('click',()=>{
  const next=document.documentElement.dataset.theme==='dark'?'white':'dark';
  try {localStorage.setItem('codex-quota-theme',next);}catch { /* Storage may be unavailable. */ }
  document.documentElement.dataset.theme=next;
  $('theme-toggle').setAttribute('aria-label',next==='dark'?'切换浅色配色':'切换深色配色');
  $('theme-toggle').title=next==='dark'?'切换浅色配色':'切换深色配色';
});
$('refresh').addEventListener('click',refresh);
$('edit-scheduler').addEventListener('click',()=>focusAllocation('scheduler_mode'));
$('edit-concurrency').addEventListener('click',()=>focusAllocation('account_max_concurrency'));
document.querySelectorAll('[data-view]').forEach(button=>button.addEventListener('click',()=>showView(button.dataset.view)));
$('auto-select').addEventListener('click',()=>mutate('/serial-active','DELETE',undefined,'已恢复自动调配，后续请求重新选择账号。'));
$('unban-all').addEventListener('click',()=>confirmOperation('清除插件冷却','将清除插件记录的隔离和恢复等待状态。请先确认相关账号的上游额度已恢复。',()=>mutate('/unban-all','POST',{},'已清除插件冷却。')));
$('retry-all').addEventListener('click',()=>confirmOperation('恢复已阻止的预热重试','仅清除因失败而被阻止的预热记录。已确认周期、等待间隔和每日预算继续保留。',()=>mutate('/warmup-retry','POST',{all:true},'已恢复被阻止的预热重试。')));
$('cancel-operation').addEventListener('click',()=>{$('operation-dialog').close();pendingOperation=null;});
$('confirm-operation').addEventListener('click',()=>{const fn=pendingOperation;pendingOperation=null;$('operation-dialog').close();fn?.();});
$('search').addEventListener('input',()=>{if(state) renderAccounts();});
$('edit-pool-weights').addEventListener('click',()=>focusAllocation('pool_weekly_capacity_weights-team_standard'));
$('edit-pool-5h-weights').addEventListener('click',()=>focusAllocation('pool_5h_capacity_weights-team_standard'));
$('auto-refresh').addEventListener('change',schedule);
$('login').addEventListener('submit',event=>{
  event.preventDefault();
  const candidate = validKey($('management-key').value);
  if (!candidate) { notice('请输入有效的管理密钥。'); return; }
  authEpoch++; key = candidate; manual = true;pendingRemember=$('remember-login').checked;
  if(!pendingRemember)forgetLogin();
  $('management-key').value = ''; refresh();
});
window.addEventListener('storage',event=>{
  syncTheme();
  if (!event.key || event.key===panelSessionName(base) || /^(cli-proxy-auth|managementKey|apiBase|apiUrl|isLoggedIn)/.test(event.key)) {
    if(!event.key||event.key==='isLoggedIn'&&event.newValue!=='true'||/^(cli-proxy-auth|managementKey)/.test(event.key)&&event.newValue===null)forgetLogin();
    const next = readStoredKey();
    if (next !== storedKey || event.key === null || (event.key === 'isLoggedIn' && event.newValue !== 'true')) {
      storedKey = next; login('CPA 登录信息已变化，请重新连接。');
    }
  }
});
document.addEventListener('visibilitychange',()=>{clearTimeout(timer); if(!document.hidden && key) refresh();});
matchMedia('(prefers-color-scheme: dark)').addEventListener('change',syncTheme);
try { if(parent !== window) new MutationObserver(syncTheme).observe(parent.document.documentElement,{attributes:true,attributeFilter:['data-theme']}); } catch { /* Same-origin embedding is optional. */ }
syncTheme(); key = storedKey; refresh();

setInterval(()=>{if(!document.hidden)document.querySelectorAll('[data-countdown]').forEach(updateCountdown);},1000);
