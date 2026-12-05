"use strict";

(function () {
  let csrfToken = "";
  let pollTimer = null;
  let allNodes = [];
  let settingsLoaded = false;

  const loginView = document.getElementById("login-view");
  const appView = document.getElementById("app-view");
  const toastEl = document.getElementById("toast");

  const loginForm = document.getElementById("login-form");
  const tokenInput = document.getElementById("token-input");
  const logoutBtn = document.getElementById("logout-btn");

  const engineBadge = document.getElementById("engine-badge");
  const proxyEndpoint = document.getElementById("proxy-endpoint");
  const dlRateEl = document.getElementById("dl-rate");
  const ulRateEl = document.getElementById("ul-rate");
  const activeConnsEl = document.getElementById("active-conns");

  const subMetaEl = document.getElementById("sub-meta");
  const importForm = document.getElementById("import-form");
  const subUrlInput = document.getElementById("sub-url");
  const subYamlInput = document.getElementById("sub-yaml");
  const refreshSubBtn = document.getElementById("refresh-sub-btn");
  const probeLatencyBtn = document.getElementById("probe-latency-btn");
  const probeSpeedBtn = document.getElementById("probe-speed-btn");

  const settingsForm = document.getElementById("settings-form");
  const prefRegionInput = document.getElementById("pref-region");
  const videoPoolSizeInput = document.getElementById("video-pool-size");
  const generalPoolSizeInput = document.getElementById("general-pool-size");
  const autoRefreshHoursInput = document.getElementById("auto-refresh-hours");
  const proxyUserInput = document.getElementById("proxy-user");
  const proxyPassInput = document.getElementById("proxy-pass");

  const poolSummaryEl = document.getElementById("pool-summary");
  const trafficBarsEl = document.getElementById("traffic-bars");
  const nodeCountsEl = document.getElementById("node-counts");
  const filterRegionEl = document.getElementById("filter-region");
  const filterStatusEl = document.getElementById("filter-status");
  const nodesTbody = document.getElementById("nodes-tbody");

  let toastTimer = null;
  function showToast(msg, isError) {
    toastEl.textContent = msg;
    toastEl.classList.remove("hidden", "toast-error");
    if (isError) {
      toastEl.classList.add("toast-error");
    }
    if (toastTimer) {
      clearTimeout(toastTimer);
    }
    toastTimer = setTimeout(function () {
      toastEl.classList.add("hidden");
    }, 3500);
  }

  async function api(path, options) {
    const opts = options ? Object.assign({}, options) : {};
    opts.credentials = "same-origin";
    const headers = Object.assign({}, opts.headers || {});
    if (opts.method === "POST") {
      headers["Content-Type"] = "application/json";
      if (csrfToken) {
        headers["X-CSRF-Token"] = csrfToken;
      }
    }
    opts.headers = headers;

    const resp = await fetch(path, opts);
    let data = {};
    try {
      data = await resp.json();
    } catch (_) {
      data = {};
    }
    if (resp.status === 401 && path !== "/api/login") {
      setLoggedOut();
      throw new Error(data.error || "请先登录");
    }
    if (!resp.ok) {
      throw new Error(data.error || "请求失败 (" + resp.status + ")");
    }
    return data;
  }

  function formatBytes(bytes) {
    if (!bytes || bytes <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let idx = 0;
    let val = bytes;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx++;
    }
    return val.toFixed(idx === 0 ? 0 : 1) + " " + units[idx];
  }

  function setLoggedIn(csrf) {
    csrfToken = csrf;
    settingsLoaded = false;
    loginView.classList.add("hidden");
    appView.classList.remove("hidden");
    refreshAll();
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(refreshAll, 3000);
  }

  function setLoggedOut() {
    csrfToken = "";
    settingsLoaded = false;
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
    appView.classList.add("hidden");
    loginView.classList.remove("hidden");
  }

  async function checkSession() {
    try {
      const me = await api("/api/me");
      if (me && me.authenticated) {
        setLoggedIn(me.csrfToken || "");
        return;
      }
    } catch (_) {
      // Not authenticated yet.
    }
    setLoggedOut();
  }

  async function refreshAll() {
    try {
      const [status, nodesResp] = await Promise.all([
        api("/api/status"),
        api("/api/nodes")
      ]);
      renderStatus(status);
      allNodes = Array.isArray(nodesResp.nodes) ? nodesResp.nodes : [];
      renderNodes();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  function renderStatus(st) {
    proxyEndpoint.textContent = "代理入口: " + window.location.hostname + ":" + st.proxyPort;
    dlRateEl.textContent = formatBytes(st.traffic.downloadRateBps) + "/s";
    ulRateEl.textContent = formatBytes(st.traffic.uploadRateBps) + "/s";
    activeConnsEl.textContent = String(st.traffic.activeConns || 0);
    nodeCountsEl.textContent = (st.healthyCount || 0) + "/" + (st.nodeCount || 0);

    engineBadge.classList.remove("badge-ok", "badge-danger", "badge-warn");
    if (st.mihomoRunning) {
      engineBadge.textContent = "内核运行中";
      engineBadge.classList.add("badge-ok");
    } else {
      engineBadge.textContent = "内核未就绪";
      engineBadge.classList.add("badge-danger");
    }

    probeLatencyBtn.disabled = Boolean(st.latencyTesting);
    probeLatencyBtn.textContent = st.latencyTesting ? "延迟检测中..." : "测延迟";
    probeSpeedBtn.disabled = Boolean(st.speedTesting);
    probeSpeedBtn.textContent = st.speedTesting ? "测速与解锁检测中..." : "测带宽 + 流媒体解锁";
    refreshSubBtn.disabled = !st.subscription.hasUrl;

    if (st.subscription.updatedAt && st.nodeCount > 0) {
      const used = (st.subscription.upload || 0) + (st.subscription.download || 0);
      let metaText = "节点数: " + st.nodeCount;
      if (st.subscription.total > 0) {
        metaText += " · 已用 " + formatBytes(used) + " / " + formatBytes(st.subscription.total);
      }
      if (st.subscription.maskedUrl) {
        metaText += " · " + st.subscription.maskedUrl;
      }
      subMetaEl.textContent = metaText;
    } else {
      subMetaEl.textContent = "尚未导入订阅";
    }

    if (!settingsLoaded && st.settings) {
      prefRegionInput.value = st.settings.preferredRegion || "HK";
      videoPoolSizeInput.value = String(st.settings.videoPoolSize || 4);
      generalPoolSizeInput.value = String(st.settings.generalPoolSize || 6);
      autoRefreshHoursInput.value = String(st.settings.autoRefreshHours ?? 12);
      proxyUserInput.value = st.settings.proxyUser || "";
      proxyPassInput.value = "";
      proxyPassInput.placeholder = st.settings.proxyPassSet ? "已设置密码（留空保持不变）" : "设置或修改代理密码";
      settingsLoaded = true;
    }

    const vLen = (st.pools && st.pools.videoPool ? st.pools.videoPool.length : 0);
    const sLen = (st.pools && st.pools.streamingPool ? st.pools.streamingPool.length : 0);
    const gLen = (st.pools && st.pools.generalPool ? st.pools.generalPool.length : 0);
    poolSummaryEl.textContent = "视频并行池 " + vLen + " 节点 · 流媒体池 " + sLen + " 节点 · 日常粘性池 " + gLen + " 节点";

    renderTrafficBars(st.traffic.nodeStats || []);
  }

  function renderTrafficBars(stats) {
    const items = [];
    if (!stats.length) {
      const empty = document.createElement("div");
      empty.className = "muted small";
      empty.textContent = "当前无活跃连接，设备配置代理 " + window.location.hostname + " 后即可看到并行分发流量。";
      trafficBarsEl.replaceChildren(empty);
      return;
    }

    let maxVal = 1;
    stats.forEach(function (item) {
      const score = (item.activeConns || 0) * 100000 + (item.downloadBytes || 0);
      if (score > maxVal) maxVal = score;
    });

    stats.slice(0, 10).forEach(function (item) {
      const row = document.createElement("div");
      row.className = "traffic-row";

      const nameEl = document.createElement("div");
      nameEl.className = "mono";
      nameEl.textContent = item.name;

      const track = document.createElement("div");
      track.className = "bar-track";
      const fill = document.createElement("div");
      fill.className = "bar-fill";
      const score = (item.activeConns || 0) * 100000 + (item.downloadBytes || 0);
      const pct = Math.max(4, Math.min(100, Math.round((score / maxVal) * 100)));
      fill.style.width = pct + "%";
      track.appendChild(fill);

      const meta = document.createElement("div");
      meta.className = "mono small muted";
      meta.textContent = item.activeConns + " 连接 · " + formatBytes(item.downloadBytes);

      row.appendChild(nameEl);
      row.appendChild(track);
      row.appendChild(meta);
      items.push(row);
    });
    trafficBarsEl.replaceChildren.apply(trafficBarsEl, items);
  }

  function renderNodes() {
    const regionFilter = filterRegionEl.value;
    const statusFilter = filterStatusEl.value;

    const filtered = allNodes.filter(function (n) {
      if (regionFilter !== "ALL" && n.region !== regionFilter) return false;
      if (statusFilter === "HEALTHY" && (n.disabled || n.latencyMs <= 0)) return false;
      if (statusFilter === "POOLS" && !n.inVideoPool && !n.inStreamingPool && !n.inGeneralPool) return false;
      return true;
    });

    if (!filtered.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.setAttribute("colspan", "7");
      td.className = "muted";
      td.textContent = "暂无匹配节点";
      tr.appendChild(td);
      nodesTbody.replaceChildren(tr);
      return;
    }

    const rows = filtered.map(function (n) {
      const tr = document.createElement("tr");

      const nameTd = document.createElement("td");
      nameTd.textContent = n.name + " (" + n.type + ")";

      const regionTd = document.createElement("td");
      regionTd.className = "mono";
      regionTd.textContent = n.region;

      const poolsTd = document.createElement("td");
      if (n.inVideoPool) poolsTd.appendChild(makeBadge("视频", "badge-pool"));
      if (n.inStreamingPool) poolsTd.appendChild(makeBadge("流媒体", "badge-pool"));
      if (n.inGeneralPool) poolsTd.appendChild(makeBadge("日常", "badge-pool"));
      if (!n.inVideoPool && !n.inStreamingPool && !n.inGeneralPool) {
        const dash = document.createElement("span");
        dash.className = "muted";
        dash.textContent = "-";
        poolsTd.appendChild(dash);
      }

      const latTd = document.createElement("td");
      latTd.className = "mono";
      if (n.latencyMs > 0) {
        latTd.appendChild(makeBadge(n.latencyMs + " ms", n.latencyMs < 150 ? "badge-ok" : "badge-warn"));
      } else if (n.latencyMs < 0) {
        latTd.appendChild(makeBadge("超时", "badge-danger"));
      } else {
        latTd.textContent = "未测";
      }

      const speedTd = document.createElement("td");
      speedTd.className = "mono";
      speedTd.textContent = n.speedMbps > 0 ? n.speedMbps.toFixed(1) + " Mbps" : "-";

      const unlockTd = document.createElement("td");
      if (n.unlockNetflix) unlockTd.appendChild(makeBadge("NF", "badge-ok"));
      if (n.unlockDisney) unlockTd.appendChild(makeBadge("D+", "badge-ok"));
      if (!n.unlockNetflix && !n.unlockDisney) {
        const dash = document.createElement("span");
        dash.className = "muted";
        dash.textContent = "-";
        unlockTd.appendChild(dash);
      }

      const actionTd = document.createElement("td");
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-sm " + (n.disabled ? "btn-secondary" : "btn-ghost");
      btn.textContent = n.disabled ? "已禁用 (点击启用)" : "启用中 (点击禁用)";
      btn.addEventListener("click", function () {
        toggleNode(n.name, !n.disabled);
      });
      actionTd.appendChild(btn);

      tr.appendChild(nameTd);
      tr.appendChild(regionTd);
      tr.appendChild(poolsTd);
      tr.appendChild(latTd);
      tr.appendChild(speedTd);
      tr.appendChild(unlockTd);
      tr.appendChild(actionTd);
      return tr;
    });

    nodesTbody.replaceChildren.apply(nodesTbody, rows);
  }

  function makeBadge(text, cls) {
    const span = document.createElement("span");
    span.className = "badge " + cls;
    span.textContent = text;
    return span;
  }

  async function toggleNode(name, disabled) {
    try {
      await api("/api/nodes/toggle", {
        method: "POST",
        body: JSON.stringify({ name: name, disabled: disabled })
      });
      showToast((disabled ? "已禁用节点: " : "已启用节点: ") + name, false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  loginForm.addEventListener("submit", async function (e) {
    e.preventDefault();
    try {
      const res = await api("/api/login", {
        method: "POST",
        body: JSON.stringify({ token: tokenInput.value })
      });
      tokenInput.value = "";
      setLoggedIn(res.csrfToken || "");
      showToast("登录成功", false);
    } catch (err) {
      showToast(err.message, true);
    }
  });

  logoutBtn.addEventListener("click", async function () {
    try {
      await api("/api/logout", { method: "POST", body: "{}" });
    } catch (_) {
      // Ignore logout error and clear UI state.
    }
    window.location.reload();
  });

  importForm.addEventListener("submit", async function (e) {
    e.preventDefault();
    const urlVal = subUrlInput.value.trim();
    const yamlVal = subYamlInput.value.trim();
    if (!urlVal && !yamlVal) {
      showToast("请输入订阅链接或粘贴配置内容", true);
      return;
    }
    try {
      const res = await api("/api/subscription/import", {
        method: "POST",
        body: JSON.stringify({ url: urlVal, yaml: yamlVal })
      });
      subYamlInput.value = "";
      showToast("导入成功，共 " + res.nodeCount + " 个有效节点，正在自动测延迟", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  refreshSubBtn.addEventListener("click", async function () {
    try {
      const res = await api("/api/subscription/refresh", { method: "POST", body: "{}" });
      showToast("订阅更新成功，共 " + res.nodeCount + " 个节点", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  probeLatencyBtn.addEventListener("click", async function () {
    try {
      await api("/api/probe/latency", { method: "POST", body: "{}" });
      showToast("已启动全节点延迟检测", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  probeSpeedBtn.addEventListener("click", async function () {
    try {
      await api("/api/probe/speed", { method: "POST", body: "{}" });
      showToast("已启动带宽与流媒体解锁检测（约需 20~60 秒）", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  settingsForm.addEventListener("submit", async function (e) {
    e.preventDefault();
    try {
      await api("/api/settings", {
        method: "POST",
        body: JSON.stringify({
          preferredRegion: prefRegionInput.value,
          videoPoolSize: Number(videoPoolSizeInput.value),
          generalPoolSize: Number(generalPoolSizeInput.value),
          autoRefreshHours: Number(autoRefreshHoursInput.value),
          proxyUser: proxyUserInput.value.trim(),
          proxyPass: proxyPassInput.value
        })
      });
      settingsLoaded = false;
      showToast("策略配置已保存并热更新", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  filterRegionEl.addEventListener("change", renderNodes);
  filterStatusEl.addEventListener("change", renderNodes);

  checkSession();
})();
