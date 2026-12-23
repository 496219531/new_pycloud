(() => {
  "use strict";
  const $ = id => document.getElementById(id);
  const all = (selector, root = document) => Array.from(root.querySelectorAll(selector));
  const drawer = $("drawer"), search = $("search-box"), filter = $("filter");
  const tabs = {
    nodes: ["节点、地址或标签", "server"], services: ["服务或节点", "cube"],
    pools: ["任务池或节点", "layers"], jobs: ["作业或编排器", "clipboard"]
  };
  const titles = {nodes:"节点", services:"服务实例", pools:"任务池", "job-queue":"编排器",
    "job-timing":"作业耗时 · 毫秒", "recent-jobs":"最近作业", "waiting-jobs":"等待队列"};
  const labels = {
    node_id:"节点", instance_id:"实例 ID", control_addr:"控制地址", healthy:"在线状态",
    schedulable:"调度状态", "node quota":"任务占用", "proc quota":"进程占用", "accept deploy":"允许部署",
    "deploy reason":"部署说明", drain:"排空", enabled:"启用", pycloud:"版本", python:"Python",
    "active runtimes":"运行环境", "effective tags":"生效标签", "managed tags":"管理标签",
    "capability tags":"能力标签", "legacy node tags":"注册标签", "task cap":"任务容量", "task used":"已用任务位",
    "task free":"空闲任务位", queued:"排队任务", running:"运行中", "svc cap":"服务容量",
    "svc used":"服务占用", "svc avail":"可用服务位", "pool cap":"任务池容量", "pool used":"任务池占用",
    "pool avail":"可用池位", reason:"状态说明", notes:"备注", heartbeat:"最近心跳", actions:"操作",
    service_name:"服务名称", service_id:"服务 ID", node_healthy:"节点在线", status:"状态", resource:"资源健康",
    readiness:"就绪状态", stage:"阶段", workers:"进程", alive:"存活", in_flight:"执行中",
    calls:"调用数", errors:"错误数", avg_total_ms:"平均耗时 (ms)", deployed_at:"部署时间",
    lease_expire_at:"租约到期", readiness_reason:"就绪说明", dependency_modules:"依赖模块",
    failure_reason:"失败原因", http_base_url:"服务地址", pool_name:"任务池名称", pool_id:"任务池 ID",
    owner_client_id:"客户端", tasks:"任务数", code_version:"代码版本", last_heartbeat_at:"上次心跳",
    owner:"编排器", current_job_id:"当前作业", current_status:"状态", current_phase:"执行阶段", pool_action:"池操作",
    current_total_ms:"总耗时 (ms)", waiting:"排队", terminal:"已结束", job_count:"作业数", job_id:"作业 ID",
    submitted_at:"提交时间", finished_at:"结束时间", final_result:"结果预览", error:"错误信息", priority:"优先级",
    position:"位置", completed_tasks:"任务进度", active_nodes:"在线 / 目标", reused_tasks:"复用结果",
    scope:"范围", avg_queue_wait_ms:"排队", avg_running_tasks_ms:"计算", max_total_ms:"最长耗时",
    avg_pool_prepare_ms:"任务池准备", avg_fanout_globals_ms:"全局数据分发", avg_finalize_ms:"汇总",
    avg_terminal_writeback_ms:"结果写回", avg_first_result_wait_ms:"首个结果", avg_warmup_ms:"预热",
    avg_child_decode_ms:"平均解码", avg_child_invoke_ms:"平均调用", avg_child_encode_ms:"平均编码",
    last_executor_create_ms:"执行器创建", executor_rebuild_count:"执行器重建", executor_create_count:"执行器创建数",
    pool_create_count:"新建池数",pool_reuse_count:"复用池数",pool_rebuild_count:"重建池数"
  };
  const words = {
    yes:"是", no:"否", running:"运行中", succeeded:"已完成", ready:"已就绪", lost:"离线",
    stopped:"已停止", failed:"失败", error:"错误", cancelled:"已取消", waiting:"排队中", pending:"待处理",
    initializing:"初始化", starting:"启动中", draining:"排空中", healthy:"正常", degraded:"降级",
    reconnecting:"重连中", recovering:"恢复中", waiting_for_storage:"等待存储", rebuilding_results:"重建结果",
    preparing:"准备中", resolving_refs:"读取输入", selecting_nodes:"选择节点", terminal_writeback:"写入结果",
    finalize:"汇总中", fanout_globals:"同步全局数据", running_tasks:"计算中", embedded:"内置编排器",
    "current-job":"当前作业", "embedded-job-orch":"内置编排器", "-":"—"
  };
  const visible = {
    nodes:[1,4,5,6,7,12,32,33], services:[1,3,6,8,10,11,12,14,15,19],
    pools:[1,3,6,8,10,11,12,13,24], "job-queue":[1,3,5,6,7,10,15,16,17],
    "waiting-jobs":[1,3,4,5,6,7], "recent-jobs":[1,3,4,5,6,8], "job-timing":[1,2,3,6,9,10,16]
  };
  const sections = all(".ops-section"), state = new Map();
  const data = JSON.parse($("initial").textContent);
  let active, since = data.content_key, ages, received, timer, loading = false, noticeTimer;
  const saved = (key, fallback) => {try {return localStorage.getItem("pycloud.ops."+key) ?? fallback;}catch {return fallback;}};
  const save = (key, value) => {try {localStorage.setItem("pycloud.ops."+key, value);}catch {}};
  const el = (tag, text, cls) => {
    const item = document.createElement(tag);
    if (text != null) item.textContent = text;
    if (cls) item.className = cls;
    return item;
  };
  const word = text => words[text.toLowerCase()] || text;
  const icon = name => {
    const svg = document.createElementNS("http://www.w3.org/2000/svg","svg");
    const use = document.createElementNS(svg.namespaceURI, "use");
    use.setAttribute("href","#"+name);
    svg.append(use);
    return svg;
  };
  function status(text, tone) {return el("span",text,"status badge-"+tone);}
  function overview(m) {
    const [healthy, total] = m.nodes.split("/").map(Number);
    const [running, services] = m.services.split("/").map(Number);
    const ratio = (key, used, cap) => $(key+"-count").replaceChildren(String(used),el("span"," / "+cap));
    ratio("nodes", healthy, total);
    ratio("services", running, services);
    $("nodes-note").replaceChildren(m.schedulable+" 可调度 · ",el(total>healthy?"b":"span",(total-healthy)+" 离线"));
    $("services-note").textContent = services ? (services-running)+" 个未运行" : "暂无注册服务";
    $("pools-count").textContent = m.task_pools;
    $("pools-note").textContent = m.pool_inflight+" 个任务执行中";
    $("jobs-count").textContent = m.jobs;
    $("jobs-note").replaceChildren(m.running_jobs+" 运行中 · ",
      el(m.reconnecting?"b":"span",m.reconnecting ? m.reconnecting+" 重连中" : m.recent_jobs+" 条近期记录"));
    all("#tabs span").forEach((item,i) => item.textContent = [total,services,m.task_pools,Number(m.jobs)+m.running_jobs][i]);
  }
  function pulse(snapshot) {
    ages = snapshot.heartbeat_ages;
    received = Date.now();
    const now = new Date().toLocaleTimeString("zh-CN",{hour12:false});
    $("sync").className = $("interval").value === "0" ? "paused" : "";
    $("sync").lastElementChild.textContent = now+" 已更新";
    $("warning").hidden = true;
    tick();
  }
  function tick() {
    if (!ages || document.hidden) return;
    for (const cell of all(".heartbeat")) {
      const age = ages[cell.parentNode.dataset.instance];
      if (!Number.isFinite(age)) continue;
      const s = age + Math.floor((Date.now()-received)/1000);
      cell.textContent = s<60 ? s+" 秒前" : s<3600 ? Math.floor(s/60)+" 分钟前" : Math.floor(s/3600)+" 小时前";
    }
  }
  function decorate(section) {
    const key = section.dataset.table, table = section.querySelector("table");
    const headings = table.tHead.rows[0].cells;
    if (!section.columns) {
      section.querySelector("h2").textContent = titles[key];
      table.setAttribute("aria-label", titles[key]);
      section.columns = Array.from(headings, h => h.textContent);
      if (key !== "nodes" && key !== "waiting-jobs") {
        table.tHead.rows[0].append(el("th","操作"));
      }
      section.columns.forEach((name,i) => {
        headings[i].textContent = labels[name] || name;
        headings[i].title = name;
        if (!visible[key].includes(i+1)) headings[i].classList.add("omit");
      });
    }
    section.rows = [];
    for (const row of Array.from(table.tBodies[0].rows)) {
      if (row.cells[0]?.colSpan > 1) {row.remove(); continue;}
      const cells = Array.from(row.cells);
      const raw = cells.map(c => c.textContent.trim());
      const has = (index, value) => raw[index-1] === value;
      const entry = {row, cells, raw, fields:section.columns, key};
      let type = "";
      cells.forEach((cell,i) => {
        const name = section.columns[i];
        if (!visible[key].includes(i+1)) cell.classList.add("omit");
        cell.dataset.label = headings[i].textContent;
        if (name === "actions") return;
        const badge = cell.querySelector(".badge");
        if (badge) {
          badge.textContent = word(raw[i]);
          if (/initializing|pending|starting|degraded/i.test(raw[i])) badge.className="badge badge-warn";
        } else if (name.endsWith("_at") && !isNaN(Date.parse(raw[i]))) {
          const t = new Date(raw[i]);
          cell.title = t.toLocaleString("zh-CN");
          cell.textContent = t.toLocaleString("sv-SE").slice(5,19);
        } else if (name === "current_phase" && ["reconnecting","waiting_for_storage","recovering","rebuilding_results"].includes(raw[i])) {
          cell.replaceChildren(status(word(raw[i]),"warn"));
        } else if (["current_phase","scope","owner"].includes(name)) cell.textContent = word(raw[i]);
        else if (!raw[i] || raw[i] === "-") cell.textContent = "—";
      });
      if (key === "nodes") {
        const online = has(4,"yes"), drain = has(10,"yes"), enabled = has(11,"yes");
        type = !online ? "离线" : !enabled ? "已停用" : drain ? "排空中" : !has(5,"yes") ? "暂停调度" : "可调度";
        row.classList.toggle("stale-row",!online);
        cells[0].replaceChildren(el("span",raw[0],"main-label"), el("span",raw[2] === "" ? "未配置控制地址" : raw[2],"address"));
        if (raw[29] && !online) cells[0].append(el("span",raw[29],"sub"));
        cells[3].replaceChildren(status(online?"在线":"离线",online?"good":"bad"));
        cells[4].replaceChildren(el("span",online ? type : "不可用", "badge badge-"+(type==="可调度"?"good":online?"warn":"neutral")));
        const percent = Math.min(100,Math.round(100*Number(raw[19])/Math.max(1,Number(raw[18]))));
        const meter = el("div",null,"meter"+(percent>=100?" full":percent>=80?" warm":""));
        const bar = el("i"); bar.style.width = percent+"%"; meter.append(bar);
        cells[5].replaceChildren(el("b",raw[19]+" / "+raw[18])," · "+raw[21]+" 排队",meter);
        cells[6].replaceChildren("服务 "+raw[24]+" / "+raw[23],el("span","任务池 "+raw[27]+" / "+raw[26],"sub"));
        if (!online) {
          for (const cell of [cells[5],cells[6]]) {cell.title="离线前最后一次上报";cell.classList.add("muted");}
        }
        entry.forms = document.createDocumentFragment();
        entry.forms.append(...cells[32].childNodes);
      } else {
        const statusColumn = section.columns.indexOf(key==="job-queue"?"current_status":"status");
        if (statusColumn >= 0) {
          type = row.classList.contains("stale-row") ? "离线" : word(raw[statusColumn]);
          if (key === "job-queue" && has(3,"no")) type="离线";
          else if (key === "job-queue" && has(7,"reconnecting")) type="重连中";
          if (type === "离线") cells[statusColumn].replaceChildren(status(type,"bad"));
        }
        if (key === "job-queue") {
          cells[2].replaceChildren(status(has(3,"yes")?"在线":"离线",has(3,"yes")?"good":"bad"));
          const [done,total]=raw[14].split("/").map(Number);
          if (total>0) {
            const meter=el("div",null,"meter"), bar=el("i");
            bar.style.width=Math.min(100,100*done/total)+"%";
            meter.append(bar);
            cells[14].append(meter);
          }
        }
        if (key === "waiting-jobs") {
          type = "排队中";
          for (const btn of all("button",row)) btn.textContent=btn.textContent==="up"?"上移":"下移";
        }
        cells[0].classList.add("main-label");
      }
      cells[0].classList.add("identity");
      if (key !== "waiting-jobs") {
        const btn = el("button",key==="nodes"?"管理":"详情","more");
        btn.type="button";
        btn.append(icon("chevron"));
        btn.addEventListener("click",() => showDetail(entry));
        (key==="nodes" ? cells[32] : row.insertCell()).append(btn);
      }
      entry.type = type;
      entry.text = raw.slice(0,key==="nodes"?-1:undefined).join(" ").toLowerCase()+" "+type;
      section.rows.push(entry);
    }
  }
  function visibleSections() {return sections.filter(section => section.parentElement.dataset.page === active);}
  function applyFilter() {
    const q = search.value.trim().toLowerCase();
    let shown=0, total=0;
    for (const section of visibleSections()) {
      const key = section.dataset.table;
      if (key==="job-timing" && (q || filter.value)) {section.hidden=true;continue;}
      section.hidden=false;
      let count=0;
      for (const entry of section.rows) {
        const match = !filter.value || entry.type===filter.value || (active==="nodes" &&
          (filter.value==="在线" && entry.type!=="离线" || filter.value==="需关注" && entry.type!=="可调度"));
        entry.row.hidden = !match || !entry.text.includes(q);
        if (!entry.row.hidden) count++;
      }
      const empty = section.querySelector(".empty");
      empty.hidden = count>0;
      if (!count) empty.replaceChildren(icon(tabs[active][1]),section.rows.length ? "没有匹配的记录" : "暂无"+titles[key]);
      if (key!=="job-timing") {shown+=count;total+=section.rows.length;}
    }
    $("count").textContent = "显示 "+shown+" / "+total+" 条记录";
    $("hint").textContent = document.body.classList.contains("show-details") ? "横向滚动查看全部字段" :
      active==="nodes" ? "离线节点显示最后上报的数据" : active==="jobs" ? "仅排队中的作业可调整顺序" : "查看详情可定位异常原因";
    state.set(active,{query:search.value,status:filter.value});
  }
  function options() {
    const current = filter.value;
    const choices = new Set(active==="nodes" ? ["在线","离线","需关注"] : []);
    for (const section of visibleSections()) for (const entry of section.rows) if (entry.type) choices.add(entry.type);
    if (current) choices.add(current);
    filter.replaceChildren(new Option("全部状态",""),...Array.from(choices,x=>new Option(x==="—"?"空闲":x,x)));
    filter.value=current;
  }
  function switchPage() {
    const hash = location.hash.slice(1).replace(/^ops-|\-body$/g,"");
    active = Object.hasOwn(tabs,hash) ? hash : hash.includes("job")?"jobs":"nodes";
    for (const page of all("[data-page]")) page.hidden=page.dataset.page!==active;
    for (const tab of all("#tabs a")) {
      if (tab.hash==="#"+active) tab.setAttribute("aria-current","page");
      else tab.removeAttribute("aria-current");
    }
    search.placeholder = "搜索"+tabs[active][0];
    const previous = state.get(active);
    search.value = previous?.query || "";
    filter.value="";
    options();
    if (previous?.status) filter.value=previous.status;
    applyFilter();
  }
  function showDetail(entry) {
    const {key, fields, raw, forms} = entry;
    $("detail-title").textContent = titles[key]+" · "+(key==="nodes"?raw[0]:raw[2] || raw[0]);
    const content=$("detail-content");
    content.replaceChildren();
    if (forms) {
      const actions=el("div",null,"actions");
      content.append(el("h3","节点管理"), actions);
      const labels = {cordon:"暂停调度",uncordon:"恢复调度",drain:"排空节点",undrain:"结束排空",disable:"停用",enable:"启用"};
      for (const form of all("form",forms.cloneNode(true))) {
        const action=form.action.split("/").pop();
        const btn=form.querySelector("button");
        if (labels[action]) {
          if (["disable","enable"].includes(action)) continue;
          const scheduling = raw[10]==="yes" ? "cordon" : "uncordon";
          const draining = raw[9]==="yes" ? "undrain" : "drain";
          if (action!==scheduling && action!==draining) continue;
          btn.textContent=labels[action];
          form.dataset.confirm="确定对 "+raw[0]+" 执行“"+labels[action]+"”？";
          actions.append(form);
        } else {
          const input = form.querySelector("input");
          if (action==="notes") {
            input.placeholder="节点备注"; input.setAttribute("aria-label","节点备注"); btn.textContent="保存备注";
          } else if (input) {
            input.required=true;input.placeholder="管理标签";input.setAttribute("aria-label","管理标签");
            btn.textContent="添加";form.querySelector("[value=remove]").textContent="移除";
          } else {
            const select=form.querySelector("select");
            if (!select.options.length) continue;
            select.setAttribute("aria-label","能力标签");btn.textContent="添加能力标签";
          }
          content.append(form);
        }
      }
    }
    const list=el("dl");
    fields.forEach((field,i)=>{
      if (field==="actions") return;
      let value=raw[i] || "—";
      if (field==="heartbeat") value=entry.cells[i].textContent;
      if (field==="node quota") value="任务 "+raw[19]+" / "+raw[18]+" · 空闲 "+raw[20]+"\n排队 "+entry.row.dataset.queue+" · 可接收 "+entry.row.dataset.credit;
      if (field==="proc quota") value="服务 "+raw[24]+" / "+raw[23]+"\n任务池 "+raw[27]+" / "+raw[26];
      if (["healthy","schedulable","accept deploy","drain","enabled","node_healthy","current_phase","status","current_status","readiness","resource"].includes(field)) value=word(value);
      if (field==="deploy reason" && value==="accepting service deploy") value="允许部署服务";
      if (field==="deploy reason" && value==="service deploy disabled") value="已关闭服务部署";
      list.append(el("dt",labels[field]||field), el("dd",value));
    });
    content.append(el("h3","详细信息"),list);
    clearTimeout(timer);
    drawer.showModal();
    drawer.scrollTop=0;
  }
  function notice(text, error=false) {
    clearTimeout(noticeTimer);
    $("notice").textContent=text;
    $("notice").classList.toggle("error",error);
    $("notice").hidden=false;
    noticeTimer=setTimeout(()=>$("notice").hidden=true,3500);
  }
  document.addEventListener("submit",async event=>{
    const form=event.target;
    event.preventDefault();
    if (form.dataset.confirm && !confirm(form.dataset.confirm)) return;
    const body=new URLSearchParams(new FormData(form));
    const submitter=event.submitter;
    if (submitter?.name) body.set(submitter.name,submitter.value);
    const buttons=all("button",form);
    buttons.forEach(btn=>btn.disabled=true);
    try {
      const response=await fetch(form.action,{method:"POST",headers:{Accept:"application/json"},body});
      const result=await response.json();
      if (!response.ok || !result.ok) throw Error(result.error || "HTTP "+response.status);
      drawer.close();
      notice("操作已完成");
      await refresh(true);
    } catch(err) {
      const msg="操作失败 · "+err.message;
      if (drawer.open) {
        let alert=drawer.querySelector('[role="alert"]');
        if (!alert) {alert=el("div",null,"badge-bad");alert.setAttribute("role","alert");$("detail-content").prepend(alert);}
        alert.textContent=msg;
        drawer.scrollTop=0;
      } else notice(msg,true);
    } finally {buttons.forEach(btn=>btn.disabled=false);}
  });
  function schedule() {
    clearTimeout(timer);
    const seconds=Number($("interval").value);
    if (seconds && !document.hidden && !drawer.open) timer=setTimeout(()=>refresh(),seconds*1000);
  }
  async function refresh(force=false) {
    if (loading) {if(force) await loading; else return;}
    if (drawer.open && !force) return;
    clearTimeout(timer);
    $("reload").disabled=true;
    const controller=new AbortController();
    const timeout=setTimeout(()=>controller.abort(),10000);
    loading=(async()=>{
      try {
        const resp=await fetch("/ops/snapshot"+(force?"":"?since="+encodeURIComponent(since)),{cache:"no-store",signal:controller.signal});
        if (!resp.ok) throw Error("HTTP "+resp.status);
        const next=await resp.json();
        if (!next.ok) throw Error(next.error || "快照不可用");
        if (!next.unchanged && (force || since!==next.content_key)) {
          overview(next.metrics);
          for (const section of sections) {
            const body=section.querySelector("tbody"), wrap=body.parentNode.parentNode;
            const fragment=next.fragments[body.id];
            if (fragment===undefined || section.lastFragment===fragment) continue;
            const top=wrap.scrollTop, left=wrap.scrollLeft;
            body.innerHTML=fragment;
            decorate(section);
            section.lastFragment=fragment;
            wrap.scrollTop=top;wrap.scrollLeft=left;
          }
          options();
          applyFilter();
          since=next.content_key;
        }
        pulse(next);
      } catch(err) {
        $("sync").className="failed";
        $("warning").textContent="刷新失败，保留上次数据 · "+err.message;
        $("warning").hidden=false;
      } finally {
        clearTimeout(timeout);
        $("reload").disabled=false;
        loading=false;
        schedule();
      }
    })();
    await loading;
  }
  function theme(dark) {
    document.documentElement.classList.toggle("dark",dark);
    $("theme").replaceChildren(icon(dark?"sun":"moon"));
    save("dark",dark?"1":"0");
  }
  function details(on) {
    document.body.classList.toggle("show-details",on);
    const btn=$("ops-density-toggle");
    btn.setAttribute("aria-pressed",String(on));
    btn.title=on?"仅显示常用列":"显示全部列";
    btn.setAttribute("aria-label",btn.title);
    save("showDetails",on?"1":"0");
  }
  $("theme").onclick=()=>theme(!document.documentElement.classList.contains("dark"));
  $("ops-density-toggle").onclick=()=>{details(!document.body.classList.contains("show-details"));applyFilter();};
  $("reload").onclick=()=>refresh(true);
  $("interval").onchange=()=>{
    save("interval",$("interval").value);
    $("sync").classList.toggle("paused",$("interval").value==="0");
    if ($("interval").value==="0") schedule(); else refresh();
  };
  $("dismiss").onclick=()=>drawer.close();
  drawer.onclose=schedule;
  drawer.onclick=e=>{if(e.target===drawer && e.clientX<drawer.getBoundingClientRect().left) drawer.close();};
  document.addEventListener("click",event=>{if(!$("api").contains(event.target)) $("api").open=false;});
  document.addEventListener("visibilitychange",()=>{
    if(!document.hidden && Number($("interval").value) && !drawer.open) refresh();
    else schedule();
  });
  window.addEventListener("hashchange",switchPage);
  search.oninput=applyFilter;
  filter.onchange=applyFilter;
  theme(saved("dark","0")==="1");
  details(saved("showDetails","0")==="1");
  $("interval").value=saved("interval","5");
  sections.forEach(decorate);
  document.body.classList.add("enhanced");
  overview(data.metrics);
  switchPage();
  pulse(data);
  schedule();
  setInterval(tick,1000);
})();
