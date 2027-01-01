import {poolWeeklyDefaults,poolWeeklyLabels} from './pool.mjs';
const plans = [['team_standard','Team Standard · 1x'],['plus','Plus · 1x'],['pro_5x','Pro 5x · 当前 10x'],['team_premium','Team Premium · 10x'],['pro_20x','Pro · 20x']];
const handoff = [['threshold_only','达到使用阈值'],['reserve_aware','保留安全余量']];
// Metadata is presentation only. Defaults and validation come from the running
// plugin so an omitted YAML field is never silently saved as zero or empty.
export const weeklyAllocationLabel = policy => policy === 'weekly_remaining' ? '按周剩余比例' : '按距重置时间的日均预算';
export function continuitySummary(status) {
  if (!status) return '宿主未提供额度续行状态';
  if (!status.enabled) return '已关闭';
  if (!(Number(status.host_calls) > 0)) return '已配置 · 尚未收到宿主续行检查';
  const actions={ready:'最近检查可继续',wait:'最近检查建议等待',unavailable:'最近检查无可恢复候选',disabled:'最近检查已关闭'};
  const reasons={weekly_only_available:'仅周限账号可接续',five_hour_exhausted:'等待 5h 恢复',five_hour_recheck:'等待新观测确认 5h 恢复',pacing:'5h 余量将尽，放缓请求',pacing_recheck:'预测余量不足，等待额度复查',quota_unknown:'额度仍需确认',no_eligible_account:'当前无可用账号'};
  const action=actions[status.last_action] || '已收到宿主续行检查';
  const reason=reasons[status.last_reason];
  return action+(reason?' · '+reason:'');
}
export const fields = [
	['balanced_priority_policy','均衡优先级策略','allocation','select','按可用容量和截止时间调度：平时先用双限额号，临近自然周重置时使用纯周额度；有活动预告时，再计算哪些 5h 额度必须提前用。', [['strict_deadline','严格按重置顺序'],['reset_weighted','均衡分配与周重置补耗'],['capacity_deadline','按可用容量和截止时间']]],
	['collective_reset_window','集体重置预估区间','allocation','text','仅在知道活动时间时填写“最早/最晚”，两端都带时区，例如 2026-12-01T18:00:00+08:00/2026-12-01T20:00:00+08:00。最多相隔 24 小时，时间确定可填相同值。留空时按账号自然周期调度。'],
	['weekly_catchup_window','周重置前补耗窗口','allocation','duration','重置加权模式生效。默认 48 小时，可设 1 至 168 小时；按确认的周重置时间计算，不使用令牌过期时间。5h 账号的周重置加权最高 2 倍。'],
	['weekly_only_priority_window','周重置前新会话优先窗口','allocation','duration','仅重置加权模式生效。可设 1 至 24 小时，0 秒关闭。在此窗口内，确认仅有周限额且本轮有额度可预留的账号优先接新会话。已有可用会话继续保持绑定。'],
	['weekly_only_catchup_share_percent','周线号补耗目标份额','allocation','number','默认 15%，可设 0 至 40%。在新会话优先窗口之外，有可用 5h 额度时，这是临近周重置的周线号合计占新会话预计消耗的目标份额。0 关闭按比例补耗。5h 额度不足时仍可完整兜底。',0,40,1],
  ['scheduler_mode','调度模式','allocation','select','5h 账号为主力、仅周限账号为后备。均衡模式可选重置加权：在 5h 账号间均衡分配，周线号临近周重置时少量补耗；严格顺序和串行模式按额度池、重置先后选号。已有会话保持绑定，达到设定阈值或凭据不可用时才换号。观察对比仅记录另一种算法的选择，实际仍走传统调度。', [['balanced','均衡并发（会话粘性）'],['serial','串行调配'],['legacy','传统调度'],['shadow','观察对比'],['enforce','动态节奏控制']]],
  ['account_concurrency_enabled','限制每凭据并发','allocation','boolean','默认开启。真实请求、重试和预热共用每个 CPA 凭据的槽位；长请求保留槽位直到 CPA 确认结束。保存后立即生效。'],
  ['account_max_concurrency','每凭据最大并发','allocation','number','1 至 64，默认 2。不同 CPA 凭据独立计数，即使属于同一个账号；调低上限不会中断已开始的请求。',1,64,1],
  ['account_concurrency_wait','并发满时最长等待','allocation','duration','0 至 30 秒，默认 10 秒。两种模式的已绑定会话均等待原凭据；新会话可使用符合额度条件的空闲凭据。超时返回 503；不会突破上限。'],
  ['continuity_enabled','额度不足时自动等待恢复','allocation','boolean','需要支持额度续行的 CPA 宿主。执行前检查可用账号；所有可用账号受 5h 限制时等待恢复，再重新选号。客户端断开或到达最长等待后结束。仅周限账号仍可接续使用。'],
  ['continuity_pacing','5h 额度将尽时提前放缓','allocation','boolean','按已确认的 5h 余量与消耗速度推算，在用尽前分散请求。仅周限账号可用时继续执行。未知额度不会视为无限，手动排除统计不会解除账号限制。'],
  ['continuity_max_wait','额度恢复最长等待','allocation','duration','1 秒至 24 小时，默认 6 小时，包含放缓等待。客户端、反向代理的连接与总时长限制也必须允许该等待。'],
  ['continuity_poll_interval','等待期间重新检查间隔','allocation','duration','1 秒至 5 分钟，默认 30 秒。重新检查缓存与当前候选；额度查询仍遵守已有刷新、失败退避和 Retry-After。'],
  ['serial_allocation_policy','周额度分配方式','allocation','select','串行和均衡并发均生效。严格顺序按日均预算或周余量在同组内分配；均衡重置加权按周余量分配预计消耗，日均预算选项额外给予临近周重置最高 2 倍的权重。诊断预算仍按周余量 ÷ 距重置分钟数计算。已有会话保持绑定，排名变化只影响新会话或达到切换条件的会话。', [['sustainable','按距重置时间的日均预算'],['weekly_remaining','按周剩余比例']]],
  ['quota_default_plan','无法识别时的默认套餐','allocation','select','优先自动识别 CPA 返回的套餐；只有标签缺失、未知或缓存过期时使用此默认值。倍率是容量参考。',plans],
  ['serial_budget_rebalance_percent','无会话请求的预算再平衡阈值','allocation','number','仅影响未携带会话标识的串行请求；已有会话不会因为预算排名变化而换号。0 关闭主动再平衡，其他值仍需两次独立额度确认。',0,100,1],
  ['serial_weekly_rebalance_min_hold','无会话请求再平衡前至少持有','allocation','duration','1 分钟至 24 小时。额度耗尽或 429 不受此等待限制。'],
  ['reserve_weekly_percent','周额度保留比例','allocation','number','百分比；仅在所有账号都进入保留区时才继续使用保留区。',0,99.9,.1],
  ['serial_5h_handoff_mode','5h 换号时机','allocation','select','“额度用尽再切换”不使用静态、预测或缓存年龄预留。',[['429_only','额度用尽 / 上游限额时切换（零预留）'],['custom_threshold','达到指定使用比例'],['reserve_aware','保留指定余量'],['inherit_global','沿用通用阈值']]],
  ['serial_5h_switch_percent','5h 已用比例阈值','allocation','number','仅“达到指定使用比例”模式生效。',.1,100,.1],
  ['reserve_5h_percent','5h 预留比例','allocation','number','零预留模式忽略此项；当前选择不会偷偷扣除余量。',0,99.9,.1],
  ['serial_prefer_active_cycle','优先使用已开始的周期','allocation','boolean','在符合额度条件的账号中优先考虑已开始计时的周期。'],
  ['serial_soft_continuation','允许旧会话越过软阈值','allocation','boolean','默认关闭，达到设定阈值后该会话换号。开启时可继续使用原凭据直到真实不可用；其他会话的换号不迁移本会话，已输出内容的请求不回放。'],
  ['quota_account_plans','每个账号的套餐','allocation','plans','默认自动识别 Team Standard、Team Premium 和 Plus。手动覆盖优先于自动识别，仅影响调度参考，不会更改订阅。'],
  ['pool_weekly_capacity_weights','周额度容量倍率','allocation','weights','以基础容量 1x 计量。Team Standard、Plus 默认 1x，Pro 5x 与 Team Premium 按当前 10x 计，Pro 20x 按 20x 计。剩余量按实际百分比加权，可自定义倍率。'],
  ['pool_5h_capacity_weights','5h 额度容量倍率','allocation','weights','与周额度分别设置。默认使用 1x、10x、20x 容量倍率；仅纳入有 5h 限制且周额度可用的账号。倍率是容量参考，不代表固定调用次数。'],
  ['pool_5h_excluded_accounts','不参与 5h 统计的账号','allocation','excluded','仅勾选你已确认没有 5h 限制的账号。自动识别会跳过当前完整额度响应中未返回 5h 限制的账号；查询失败仍显示待确认。此处不改变周额度、切号或预热。'],
  ['quota_probe_on_demand','按需探测额度','allocation','boolean','默认开启。空闲时停止周期探测；新调用产生后按冷却间隔合并查询。初始化、已知周期重置和预热前校验只按事件触发。'],
  ['auth_expiry_auto_repair','自动恢复失效的认证过期标记','allocation','boolean','仅处理明确标记的长期令牌：连续两次原生额度认证成功且凭据未变化后恢复。保留 OAuth/JWT 过期限制；不增加生成或预热请求。'],
  ['reset_credits_auto_use','重置卡到期前自动使用','allocation','boolean','默认关闭。开启后，在到期前检查并消耗一张真实官方重置卡；需重新核验可用卡明细、套餐支持和已消耗额度。用量接口的适用计数不作为禁止兑换的依据。后台空闲时也检查，结果不明时停止自动消耗并提示核查。上游决定具体消耗哪张卡。'],
  ['reset_credits_auto_use_before','提前多久检查重置卡','allocation','duration','默认到期前 10 分钟；可设 1 分钟至 24 小时。按最早到期时间检查，已过期的卡不使用；服务停止或官方限制时无法保证兑换。'],
  ['warmup_enabled','自动启动账号周期','warmup','boolean','开启后优先启动所有可用账号的周/月周期，已由真实调用启动的账号计为完成。一次调用共同启动周周期和首轮 5h；后续 5h 自动尽量错峰，额度紧张时提前启动。只避让同一账号的真实请求，其他账号有流量不会阻塞全池预热；产生少量真实模型请求。'],
  ['warmup_model','预热模型','warmup','text','填写当前 CPA 支持的模型名称；不会更改客户端的默认模型。'],
  ['warmup_min_interval','两次预热至少间隔','warmup','duration','全局仅控制发送间隔，默认 1 分钟；预算与失败退避按账号独立。'],
  ['warmup_max_per_day','每账号滚动 24 小时最多预热','warmup','number','各账号独立计数，失败也计入本账号次数。',1,1000,1],
  ['warmup_retry_after','失败重试的基础等待','warmup','duration','至少 1 分钟；连续失败会延长等待，达到限制后需手动恢复。'],
  ['refresh_interval','活跃账号查询基础间隔','advanced','duration','默认 30 秒。均衡模式余量充足时降至每分钟；收到新额度响应头时延后重复查询，接近耗尽时加快。'],
  ['quota_refresh_cooldown','备用账号查询间隔','advanced','duration','30 秒至 24 小时；查询错误会独立退避。'],
  ['quota_refresh_batch','每轮最多查询账号数','advanced','number','请求按顺序发送；默认 8。',1,100,1],
  ['stale_after','快照有效期','advanced','duration','必须不短于当前账号查询间隔。'],
  ['fallback_ban','429 未提供重置时间时冷却','advanced','duration','无法确定上游重置时间时使用。'],
  ['max_ban','本地自动退避上限','advanced','duration','必须不短于上述默认冷却；不会截短上游明确要求的 Retry-After。'],
  ['half_open_probe_timeout','恢复探测预约期限','advanced','duration','1 分钟至 2 小时；同一凭据只允许一个恢复探测。已发送的探测等待真实结束，不因计时到期放出第二个。'],
  ['half_open_retry_after','恢复探测失败后的基础等待','advanced','duration','至少 1 秒且不超过默认冷却；连续失败递增退避，更长的上游冷却要求优先。'],
  ['cpa_management_url','CPA 内部管理请求地址','connection','url','旧版使用 /v0/management/api-call。v8 的 /v8/management/credentials（或 /v8/management/requests/api-call）仅用于只读隔离诊断；额度刷新、预热、调度与凭据写入暂不支持，禁止用于生产流量。'],
  ['cpa_management_key_file','管理密钥文件路径','connection','text','服务器或容器中的已挂载文件路径；面板不会读取或显示密钥内容。'],
  ['state_path','调度状态文件路径','connection','text','保存账号选择、额度缓存、冷却及预热记录。更换路径前需迁移已有状态。'],
  ['quota_url','上游额度查询地址','connection','url','默认使用 ChatGPT 原生额度接口。'],
  ['priority','调度插件优先级','expert','number','多个调度插件并存时使用，较大的优先。',-100000,100000,1],
  ['serial_switch_percent','通用已用比例阈值','expert','number','适用于通用阈值策略。',.1,100,.1],
  ['serial_handoff_mode','通用换号方式','expert','select','不覆盖单独设置的 5h 换号方式。',handoff],
  ['serial_weekly_rebalance_percent','按周剩余比例换号的优势','expert','number','百分点；仅按周剩余比例的分配方式使用。0 关闭。',0,100,1],
  ['drain_window_hours','临近重置的消耗窗口','expert','number','小时；更倾向在重置前使用剩余额度。',.1,168,.1],
  ['switch_hysteresis_percent','切换比较的余量带宽','expert','number','百分点；避免余量相近时频繁切换。',0,100,.1],
  ['prefer_reset_credits','同组优先利用官方重置卡','expert','boolean','容量与期限策略中，同组双限额号按可接续的卡数、这轮需再用的量和可提前的时间分配新请求。临期纯周、热会话和额度保留规则优先；关闭后恢复普通份额，不影响独立的到期用卡设置。'],
  ['window_order','额度窗口比较顺序','expert','select','同类额度窗口的优先顺序。', [['5h,weekly,monthly','5h → 周 → 月'],['5h,monthly,weekly','5h → 月 → 周'],['weekly,5h,monthly','周 → 5h → 月'],['weekly,monthly,5h','周 → 月 → 5h'],['monthly,5h,weekly','月 → 5h → 周'],['monthly,weekly,5h','月 → 周 → 5h']]],
  ['reserve_monthly_percent','月额度保留比例','expert','number','存在月额度窗口时使用。',0,99.9,.1],
  ['soft_limit_percent','动态调度软阈值','expert','number','已用百分比；主要用于非串行模式。',.1,100,.1],
  ['low_quota_percent','进入低余量区的比例','expert','number','剩余百分比；提升动态消耗估计分位。',.1,100,.1],
  ['sticky_seconds','会话绑定空闲有效期','allocation','number','秒；默认 1500（25 分钟）。请求和完成时续期，生成中的会话不按空闲过期；0 关闭绑定。串行和均衡均优先保持绑定，不因动态优先级变化切号；配置阈值和真实不可用仍触发换号。',0,864000,1],
  ['switch_confirmations','动态候选连续获胜次数','expert','number','主要用于非串行会话绑定切换。',1,100,1],
  ['cost_sample_limit','保留的请求成本样本数','expert','number','动态节奏评估的内存样本上限。',32,100000,1],
  ['decision_history_limit','保留的调度决策条数','expert','number','只保留脱敏后的决策记录。',1,10000,1],
  ['normal_cost_quantile','正常请求成本分位','expert','number','0 至 1，且正常 ≤ 低余量 ≤ 高成本。',.01,1,.01],
  ['guard_cost_quantile','低余量请求成本分位','expert','number','主要用于动态节奏评估。',.01,1,.01],
  ['high_cost_quantile','高成本请求成本分位','expert','number','主要用于动态节奏评估。',.01,1,.01],
  ['shadow_log_interval','观察模式日志间隔','expert','duration','0 秒关闭汇总日志。']
];

export function equal(a,b) {
  const stable = value => value && typeof value === 'object' ? Array.isArray(value) ? value.map(stable) : Object.fromEntries(Object.keys(value).sort().map(k=>[k,stable(value[k])])) : value;
  return JSON.stringify(stable(a)) === JSON.stringify(stable(b));
}
export function changesBetween(initial,draft) { return Object.fromEntries(Object.keys(draft).filter(k=>!equal(initial[k],draft[k])).map(k=>[k,draft[k]])); }
export function conflictingFields(baseline,current,changes) { return Object.keys(changes).filter(k=>!equal(baseline[k],current[k])); }

const make=(tag,cls,text)=>{const n=document.createElement(tag);if(cls)n.className=cls;if(text!==undefined)n.textContent=text;return n;};
const byId=id=>document.getElementById(id);
export function createSettingsEditor({api,notify,onSaved,onView}) {
  let initial={},draft={},raw={},loaded=false,saving=false,serial=0,accounts=[],loading=null;
  const controls=new Map();
  const form=byId('settings-form');
  function changed() {return changesBetween(initial,draft);}
  function dirty(){return loaded && Object.keys(changed()).length>0;}
  function update() {
    form.inert=saving;
    const count=Object.keys(changed()).length;
    byId('save-bar').hidden=!count && !saving;
    byId('save-summary').textContent=saving?'正在写入 CPA 并核对生效状态…':count+' 项未保存';
    byId('save-settings').disabled=saving;
    byId('discard-settings').disabled=saving;
    for (const name of ['account_max_concurrency','account_concurrency_wait']) {
      const control=controls.get(name);
      if(control)for(const input of control.closest('.setting-field').querySelectorAll('input,select'))input.disabled=!draft.account_concurrency_enabled;
    }
    const resetBefore=controls.get('reset_credits_auto_use_before');
    if(resetBefore)for(const input of resetBefore.closest('.setting-field').querySelectorAll('input,select'))input.disabled=!draft.reset_credits_auto_use;
    for (const name of ['continuity_pacing','continuity_max_wait','continuity_poll_interval']) {
      const control=controls.get(name);
      if(control)for(const input of control.closest('.setting-field').querySelectorAll('input,select'))input.disabled=!draft.continuity_enabled;
    }
    const mode=draft.serial_5h_handoff_mode;
    for(const name of ['serial_budget_rebalance_percent','serial_weekly_rebalance_min_hold','serial_prefer_active_cycle','serial_soft_continuation']) {
      const row=controls.get(name)?.closest('.setting-field');if(row)row.hidden=draft.scheduler_mode==='balanced';
    }
    for(const name of ['serial_5h_switch_percent','reserve_5h_percent']) {
      const row=controls.get(name)?.closest('.setting-field');
      if(row)row.hidden=name==='serial_5h_switch_percent'?mode!=='custom_threshold':mode!=='reserve_aware';
    }
    onSaved?.(false);
  }
  function readControl(spec,control) {
    if(spec[0]==='window_order')return control.value.split(',');
    if(spec[3]==='boolean')return control.checked;
    if(spec[3]==='number')return control.value===''?null:Number(control.value);
    if(spec[3]==='duration') {
      const unit=control.parentElement.querySelector('select').value;
      return control.value===''?null:control.value+unit;
    }
    return control.value.trim();
  }
  function writeControl(spec,control,value) {
    if(spec[3]==='boolean'){control.checked=!!value;return;}
    if(spec[3]==='duration') {
      const duration=String(value||'');
      const matches=[...duration.matchAll(/([\d.]+)(h|m|s)/g)];
      const seconds=matches.reduce((sum,m)=>sum+Number(m[1])*({h:3600,m:60,s:1}[m[2]]),0);
      const unit=seconds>0&&seconds%3600===0?'h':seconds>0&&seconds%60===0?'m':'s';
      control.value=seconds/({h:3600,m:60,s:1}[unit]);
      control.parentElement.querySelector('select').value=unit;return;
    }
    control.value=Array.isArray(value)?value.join(','):value??'';
  }
  function planRows() {
    const list=byId('account-plans');list.replaceChildren();
    const ids=[...new Set([...accounts,...Object.keys(draft.quota_account_plans||{})])].sort();
    for(const id of ids) {
      const row=make('div','plan-row'),label=make('label','',id),select=make('select');
      select.setAttribute('aria-label','套餐 '+id);
      select.append(new Option('自动识别（无法识别时用默认）',''));
      for(const [value,text]of plans)select.append(new Option(text,value));
      select.value=draft.quota_account_plans?.[id]||'';
      select.addEventListener('change',()=>{const map={...(draft.quota_account_plans||{})};if(select.value)map[id]=select.value;else delete map[id];draft.quota_account_plans=map;update();});
      label.append(select);row.append(label);list.append(row);
    }
    if(!ids.length)list.append(make('p','muted','读取到账号后可在此单独指定套餐。'));
  }
  function excludedRows() {
    const list=byId('pool-5h-exclusions');if(!list)return;list.replaceChildren();
    const selected=new Set(draft.pool_5h_excluded_accounts||[]);
    const ids=[...new Set([...accounts,...selected])].sort();
    for(const [index,id] of ids.entries()) {
      const label=make('label','pool-exclusion'),input=make('input');input.type='checkbox';input.checked=selected.has(id);input.id='pool-5h-exclude-'+index;
      input.setAttribute('aria-label','从 5h 统计排除 '+id);
      input.addEventListener('change',()=>{const next=new Set(draft.pool_5h_excluded_accounts||[]);if(input.checked)next.add(id);else next.delete(id);draft.pool_5h_excluded_accounts=[...next].sort();update();});
      label.append(input,make('span','account-id',id));list.append(label);
    }
    if(!ids.length)list.append(make('p','muted','读取到账号后可在此标记。'));
  }
  function mount() {
    for(const group of ['allocation','warmup','advanced','connection','expert'])byId('fields-'+group).replaceChildren();
    controls.clear();
    for(const spec of fields) {
      const [name,label,group,type,help]=spec;
      if(!(name in draft))continue;
      const row=make('div','setting-field');row.dataset.field=name;
      const heading=make('label','setting-label',label);heading.htmlFor='setting-'+name;
      row.append(heading);
      if(type==='plans') {
        const plansBox=make('div','');plansBox.id='account-plans';row.append(plansBox);
      } else if(type==='excluded') {
        const box=make('div','pool-exclusions');box.id='pool-5h-exclusions';row.append(box);
      } else if(type==='weights') {
        const box=make('div','capacity-weights');
        for(const [plan,text] of Object.entries(poolWeeklyLabels)) {
          const label=make('label','',text),input=make('input');input.type='number';input.min=.001;input.max=1000;input.step='any';input.required=true;
          input.id='setting-'+name+'-'+plan;input.setAttribute('aria-label',text+'容量倍率');input.value=draft[name]?.[plan]??poolWeeklyDefaults[plan];
          input.addEventListener('input',()=>{draft[name]={...poolWeeklyDefaults,...draft[name],[plan]:input.value===''?null:Number(input.value)};update();});
          label.append(input,make('span','subtext','x'));box.append(label);
          if(!controls.has(name))controls.set(name,input);
        }
        row.append(box);
      } else {
        const control=make(type==='select'?'select':'input');control.id='setting-'+name;control.name=name;
        if(type==='select')for(const [value,text]of spec[5])control.append(new Option(text,value));
        else control.type=type==='boolean'?'checkbox':type==='number'||type==='duration'?'number':type==='url'?'url':'text';
        if(type==='number'){control.min=spec[5];control.max=spec[6];control.step=spec[7];}
        if(type==='duration') {
          control.min=0;control.step='any';
          const wrapper=make('div','duration-input'),unit=make('select');unit.setAttribute('aria-label',label+'单位');
          for(const [value,text]of [['s','秒'],['m','分钟'],['h','小时']])unit.append(new Option(text,value));
          wrapper.append(control,unit);row.append(wrapper);
          unit.addEventListener('change',()=>{draft[name]=readControl(spec,control);update();});
        } else row.append(control);
        if(type!=='boolean')control.required=true;
        if(type==='text'||type==='url')control.maxLength=4096;
        control.addEventListener(type==='text'||type==='number'||type==='duration'||type==='url'?'input':'change',()=>{
          draft[name]=readControl(spec,control);row.querySelector('.field-error')?.remove();control.removeAttribute('aria-invalid');update();
        });
        controls.set(name,control);writeControl(spec,control,draft[name]);
      }
      if(help && help!=='serial'){const text=make('p','field-help',help);text.id='help-'+name;row.append(text);controls.get(name)?.setAttribute('aria-describedby',text.id);}
      byId('fields-'+group).append(row);
    }
    planRows();excludedRows();update();
  }
  async function load(force=false) {
    if(loaded&&!force)return;
    if(loading)return loading;
    const ticket=serial;
    // Rapid tab switches share one read: a late response must never remount a
    // newer draft. Reset invalidates old reads without blocking a new login.
    const pending=(async()=>{
      const [settings,config]=await Promise.all([api('/settings'),api('/config')]);
      if(ticket!==serial)return;
      raw=config;initial=structuredClone(settings.values);draft=structuredClone(initial);loaded=true;mount();
      byId('settings-unavailable').hidden=true;
    })();
    loading=pending;
    try {await pending;} finally {if(loading===pending)loading=null;}
  }
  function showErrors(errors) {
    for(const [name,message]of Object.entries(errors||{})) {
      const control=controls.get(name),row=control?.closest('.setting-field');
      if(row){control.setAttribute('aria-invalid','true');row.querySelector('.field-error')?.remove();row.append(make('p','field-error',message));}
    }
    const first=Object.keys(errors||{}).find(name=>controls.has(name));
    if(first){const group=fields.find(spec=>spec[0]===first)[2];onView(group==='connection'||group==='expert'?'advanced':group);controls.get(first).closest('details')?.setAttribute('open','');controls.get(first).focus();}
  }
  async function save(event) {
    event?.preventDefault();if(saving||!loaded)return;
    const changes=changed();if(!Object.keys(changes).length)return;
    for(const name of Object.keys(changes)) {
      const control=controls.get(name);
      for(const input of control?.closest('.setting-field')?.querySelectorAll('input,select')||[]) {
        if(!input.checkValidity()){onView(fields.find(s=>s[0]===name)[2].replace(/connection|expert/,'advanced'));input.closest('details')?.setAttribute('open','');input.reportValidity();return;}
      }
    }
    saving=true;const ticket=serial;update();
    try {
      const current=await api('/config');
      if(ticket!==serial)return;
      const conflicts=conflictingFields(raw,current,changes);
      if(conflicts.length)throw new Error('这些设置已被其他页面修改：'+conflicts.map(k=>fields.find(s=>s[0]===k)?.[1]||k).join('、')+'。请放弃当前修改并重新读取后再保存。');
      const known=Object.fromEntries(Object.entries(current).filter(([k])=>k in initial));
      const validated=await api('/settings/validate',{method:'POST',body:{config:known,changes}});
      if(ticket!==serial)return;
      let writeError=null;
      try {await api('/config',{method:'PATCH',body:validated.changes});} catch(error){writeError=error;}
      if(ticket!==serial)return;
      // A timed-out PATCH is never retried. Read back both the persisted config
      // and effective runtime before claiming success or allowing another save.
      for(let attempt=0;attempt<20;attempt++) {
        const [saved,effective]=await Promise.all([api('/config'),api('/settings')]);
        if(ticket!==serial)return;
        const names=Object.keys(validated.changes);
        const persisted=names.every(k=>equal(saved[k],validated.changes[k]));
        const applied=names.every(k=>equal(effective.values[k],validated.changes[k]));
        if(persisted&&applied){raw=saved;initial=structuredClone(effective.values);draft=structuredClone(initial);mount();notify('已保存到 CPA，设置已生效。','success');await onSaved?.(true);return;}
        if(writeError&&!persisted)throw new Error('保存结果未确认，请重新读取并核对设置；未自动重复提交。');
        await new Promise(resolve=>setTimeout(resolve,500));
      }
      throw new Error('CPA 已收到保存请求，但暂未确认运行配置生效。请重新读取核对，当前编辑内容仍保留。');
    } catch(error) {if(ticket===serial){showErrors(error.fields);notify(error.message);}}
    finally {if(ticket===serial){saving=false;update();}}
  }
  form.addEventListener('submit',save);
  byId('save-settings').addEventListener('click',save);
  byId('discard-settings').addEventListener('click',async()=>{if(saving)return;try{await load(true);notify('已重新读取 CPA 设置，未保存的修改已放弃。','success');}catch(e){notify(e.message);}});
  window.addEventListener('beforeunload',event=>{if(dirty()){event.preventDefault();event.returnValue='';}});
  return {load,dirty,
    setAccounts(values){const next=[...values].sort();if(equal(next,accounts))return;accounts=next;if(loaded){planRows();excludedRows();}},
    reset(){serial++;initial={};draft={};raw={};loaded=false;saving=false;loading=null;accounts=[];form.inert=false;controls.clear();form.querySelectorAll('.settings-fields').forEach(n=>n.replaceChildren());byId('save-bar').hidden=true;},
    isSaving:()=>saving
  };
}
