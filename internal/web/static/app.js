"use strict";

(function () {
  let csrfToken = "";
  let isDesktop = false;
  let desktopRefreshPromise = null;
  let pollTimer = null;
  let allNodes = [];
  let lastStatus = null;
  let settingsLoaded = false;
  let subUrlLoaded = false;
  let activeRegionFilter = "ALL";
  let currentProxyAddress = "";
  let currentDownloadProxyAddress = "";
  let allConnections = [];
  let customRules = [];
  let connFilterMode = "all";
  let connPaused = false;
  const dlHistory = [];
  const maxSparkSamples = 24;

  const tabTitles = {
    overview: "实时总览",
    nodes: "节点与调度",
    rules: "日志与规则",
    settings: "设置"
  };

  const ruleTargetLabels = {
    video: "视频高速并行",
    streaming: "流媒体解锁",
    general: "日常粘性并行",
    direct: "直连 (DIRECT)"
  };

  const loginView = document.getElementById("login-view");
  const appView = document.getElementById("app-view");
  const toastEl = document.getElementById("toast");

  const loginForm = document.getElementById("login-form");
  const tokenInput = document.getElementById("token-input");
  const logoutBtn = document.getElementById("logout-btn");

  const breadcrumbCurrentEl = document.getElementById("breadcrumb-current");
  const engineDot = document.getElementById("engine-dot");
  const engineBadge = document.getElementById("engine-badge");
  const navNodeCountEl = document.getElementById("nav-node-count");
  const miniDlRateEl = document.getElementById("mini-dl-rate");
  const miniUlRateEl = document.getElementById("mini-ul-rate");
  const proxyEndpointEl = document.getElementById("proxy-endpoint");
  const copyProxyBtn = document.getElementById("copy-proxy-btn");

  const routingModeBtns = document.querySelectorAll("[data-routing-mode]");
  const themeBtns = document.querySelectorAll("[data-theme-choice]");

  const proxyUrlCode = document.getElementById("proxy-url-code");
  const copyUrlBtn = document.getElementById("copy-url-btn");
  const copyShellBtn = document.getElementById("copy-shell-btn");
  const fastestNodeCodeEl = document.getElementById("fastest-node-code");
  const fastestMaintBadgeEl = document.getElementById("fastest-maint-badge");
  const copyFastestCurlBtn = document.getElementById("copy-fastest-curl-btn");
  const copyDownloadProxyBtn = document.getElementById("copy-download-proxy-btn");

  const dlRateEl = document.getElementById("dl-rate");
  const ulRateEl = document.getElementById("ul-rate");
  const dlTotalEl = document.getElementById("dl-total");
  const ulTotalEl = document.getElementById("ul-total");
  const dlSparklineEl = document.getElementById("dl-sparkline");
  const activeConnsEl = document.getElementById("active-conns");
  const nodeCountsEl = document.getElementById("node-counts");
  const kpiRegionEl = document.getElementById("kpi-region");
  const poolSummaryEl = document.getElementById("pool-summary");
  const trafficBarsEl = document.getElementById("traffic-bars");

  const poolVideoModeEl = document.getElementById("pool-video-mode");
  const poolStreamingModeEl = document.getElementById("pool-streaming-mode");
  const poolGeneralModeEl = document.getElementById("pool-general-mode");
  const poolVideoListEl = document.getElementById("pool-video-list");
  const poolStreamingListEl = document.getElementById("pool-streaming-list");
  const poolGeneralListEl = document.getElementById("pool-general-list");
  const poolResetButtons = document.querySelectorAll(".pool-reset-btn");

  const nodesHeaderCountEl = document.getElementById("nodes-header-count");
  const nodeSearchEl = document.getElementById("node-search");
  const filterStatusEl = document.getElementById("filter-status");
  const nodeSortEl = document.getElementById("node-sort");
  const regionPills = document.querySelectorAll("#region-pills .filter-pill");
  const nodesTbody = document.getElementById("nodes-tbody");

  const subMetaEl = document.getElementById("sub-meta");
  const subQuotaTextEl = document.getElementById("sub-quota-text");
  const subQuotaFillEl = document.getElementById("sub-quota-fill");
  const subExpireTextEl = document.getElementById("sub-expire-text");
  const subUpdatedTextEl = document.getElementById("sub-updated-text");
  const importForm = document.getElementById("import-form");
  const subUrlInput = document.getElementById("sub-url");
  const copySubUrlBtn = document.getElementById("copy-sub-url-btn");
  const subYamlInput = document.getElementById("sub-yaml");
  const importUrlPane = document.getElementById("import-url-pane");
  const importYamlPane = document.getElementById("import-yaml-pane");
  const importModeBtns = document.querySelectorAll("[data-import-mode]");
  const refreshSubBtn = document.getElementById("refresh-sub-btn");

  const latencyButtons = [
    document.getElementById("overview-latency-btn"),
    document.getElementById("probe-latency-btn"),
    document.getElementById("sub-latency-btn")
  ];
  const speedButtons = [
    document.getElementById("overview-speed-btn"),
    document.getElementById("probe-speed-btn"),
    document.getElementById("sub-speed-btn")
  ];
  const rebalanceBtn = document.getElementById("rebalance-btn");

  const settingsForm = document.getElementById("settings-form");
  const routingModeInput = document.getElementById("routing-mode");
  const prefRegionInput = document.getElementById("pref-region");
  const videoPoolSizeInput = document.getElementById("video-pool-size");
  const generalPoolSizeInput = document.getElementById("general-pool-size");
  const autoRefreshHoursInput = document.getElementById("auto-refresh-hours");
  const proxyHostInput = document.getElementById("proxy-host");
  const proxyPortInput = document.getElementById("proxy-port");
  const downloadProxyPortInput = document.getElementById("download-proxy-port");
  const speedProbeIntervalInput = document.getElementById("speed-probe-interval");
  const speedTestUrlsInput = document.getElementById("speed-test-urls");
  const proxyUserInput = document.getElementById("proxy-user");
  const proxyPassInput = document.getElementById("proxy-pass");
  const localSubnetsInput = document.getElementById("local-subnets");
  const resetAllOverridesBtn = document.getElementById("reset-all-overrides-btn");

  const rulesCountEl = document.getElementById("rules-count");
  const ruleForm = document.getElementById("rule-form");
  const ruleTypeInput = document.getElementById("rule-type");
  const ruleValueInput = document.getElementById("rule-value");
  const ruleTargetInput = document.getElementById("rule-target");
  const rulesTbody = document.getElementById("rules-tbody");

  const connsCountEl = document.getElementById("conns-count");
  const connFilterBtns = document.querySelectorAll("[data-conn-filter]");
  const connPauseBtn = document.getElementById("conn-pause-btn");
  const connSearchEl = document.getElementById("conn-search");
  const connsTbody = document.getElementById("conns-tbody");

  const navItems = document.querySelectorAll(".nav-item[data-tab]");
  const tabPanels = document.querySelectorAll(".tab-panel");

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
    }, 3200);
  }

  function refreshDesktopSession() {
    if (desktopRefreshPromise) {
      return desktopRefreshPromise;
    }
    desktopRefreshPromise = (async function () {
      try {
        const resp = await fetch("/api/me", { credentials: "same-origin" });
        if (!resp.ok) {
          return false;
        }
        const me = await resp.json();
        if (me && me.authenticated && me.desktopMode) {
          csrfToken = me.csrfToken || "";
          isDesktop = true;
          return true;
        }
      } catch (_) {
        // Ignore refresh error and fall through.
      }
      return false;
    })().finally(function () {
      desktopRefreshPromise = null;
    });
    return desktopRefreshPromise;
  }

  async function api(path, options) {
    const opts = options ? Object.assign({}, options) : {};
    const retried = Boolean(opts._retried);
    delete opts._retried;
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
    if (resp.status === 401 && path !== "/api/login" && path !== "/api/me") {
      if (isDesktop && !retried) {
        const refreshed = await refreshDesktopSession();
        if (refreshed) {
          return api(path, Object.assign({}, options, { _retried: true }));
        }
      }
      setLoggedOut();
      throw new Error(data.error || "请先登录");
    }
    if (resp.status === 403 && isDesktop && !retried && data && data.error === "invalid CSRF token") {
      const refreshed = await refreshDesktopSession();
      if (refreshed) {
        return api(path, Object.assign({}, options, { _retried: true }));
      }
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

  function formatDate(isoOrUnix) {
    if (!isoOrUnix) return "--";
    const d = typeof isoOrUnix === "number" ? new Date(isoOrUnix * 1000) : new Date(isoOrUnix);
    if (Number.isNaN(d.getTime()) || d.getTime() <= 0) return "--";
    return d.toLocaleDateString("zh-CN") + " " + d.toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit" });
  }

  function switchTab(tabName) {
    navItems.forEach(function (btn) {
      btn.classList.toggle("active", btn.getAttribute("data-tab") === tabName);
    });
    tabPanels.forEach(function (panel) {
      const match = panel.id === "tab-" + tabName;
      panel.classList.toggle("hidden", !match);
      panel.classList.toggle("active", match);
    });
    if (breadcrumbCurrentEl) {
      breadcrumbCurrentEl.textContent = tabTitles[tabName] || "实时总览";
    }
  }

  function applyTheme(choice) {
    if (choice === "light" || choice === "dark") {
      document.documentElement.setAttribute("data-theme", choice);
    } else {
      document.documentElement.removeAttribute("data-theme");
    }
    themeBtns.forEach(function (btn) {
      btn.classList.toggle("active", btn.getAttribute("data-theme-choice") === choice);
    });
  }

  async function copyText(text, label) {
    if (!text) return;
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        await navigator.clipboard.writeText(text);
        showToast("已复制" + label + ": " + text, false);
        return;
      }
    } catch (_) {
      // Fallback below
    }
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
      showToast("已复制" + label, false);
    } catch (_) {
      showToast("复制失败，请手动复制", true);
    }
    document.body.removeChild(ta);
  }

  function applyDesktopChrome(enabled) {
    const isMac = /Mac/i.test(navigator.platform || navigator.userAgent || "");
    document.documentElement.classList.toggle("desktop-mode", Boolean(enabled));
    document.documentElement.classList.toggle("platform-mac", Boolean(enabled && isMac));
  }

  function setLoggedIn(csrf, isDesktopMode) {
    csrfToken = csrf;
    isDesktop = Boolean(isDesktopMode);
    applyDesktopChrome(isDesktop);
    settingsLoaded = false;
    subUrlLoaded = false;
    if (isDesktopMode) {
      logoutBtn.classList.add("hidden");
    } else {
      logoutBtn.classList.remove("hidden");
    }
    loginView.classList.add("hidden");
    appView.classList.remove("hidden");
    refreshAll();
    if (pollTimer) clearInterval(pollTimer);
    pollTimer = setInterval(refreshAll, 3000);
  }

  function setLoggedOut() {
    csrfToken = "";
    isDesktop = false;
    applyDesktopChrome(false);
    settingsLoaded = false;
    subUrlLoaded = false;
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
        setLoggedIn(me.csrfToken || "", Boolean(me.desktopMode));
        return;
      }
    } catch (_) {
      // Not authenticated yet.
    }
    setLoggedOut();
  }

  async function refreshAll() {
    try {
      const reqs = [
        api("/api/status"),
        api("/api/nodes")
      ];
      if (!connPaused) {
        reqs.push(api("/api/connections"));
      }
      const results = await Promise.all(reqs);
      const status = results[0];
      const nodesResp = results[1];
      lastStatus = status;
      allNodes = Array.isArray(nodesResp.nodes) ? nodesResp.nodes : [];
      renderStatus(status);
      renderNodes();
      if (results[2]) {
        allConnections = Array.isArray(results[2].connections) ? results[2].connections : [];
        customRules = Array.isArray(results[2].rules) ? results[2].rules : [];
        renderRules();
        renderConnections();
      }
    } catch (err) {
      showToast(err.message, true);
    }
  }

  function renderSparkline(values) {
    const svgNS = "http://www.w3.org/2000/svg";
    const width = 220;
    const height = 24;
    const svg = document.createElementNS(svgNS, "svg");
    svg.setAttribute("viewBox", "0 0 " + width + " " + height);
    svg.setAttribute("preserveAspectRatio", "none");

    const pts = values.length > 1 ? values : [0, 0];
    let maxVal = 1024;
    pts.forEach(function (v) {
      if (v > maxVal) maxVal = v;
    });

    const stepX = width / Math.max(1, pts.length - 1);
    const coords = pts.map(function (v, idx) {
      const x = (idx * stepX).toFixed(1);
      const y = (height - 2 - Math.min(1, v / maxVal) * (height - 4)).toFixed(1);
      return x + "," + y;
    });

    const area = document.createElementNS(svgNS, "polygon");
    area.setAttribute("points", "0," + height + " " + coords.join(" ") + " " + width + "," + height);
    area.setAttribute("fill", "var(--spark-fill)");

    const line = document.createElementNS(svgNS, "polyline");
    line.setAttribute("points", coords.join(" "));
    line.setAttribute("fill", "none");
    line.setAttribute("stroke", "var(--spark-stroke)");
    line.setAttribute("stroke-width", "1.5");
    line.setAttribute("stroke-linejoin", "round");

    svg.appendChild(area);
    svg.appendChild(line);
    dlSparklineEl.replaceChildren(svg);
  }

  function makeStatusChip(text, dotClass, mono) {
    const wrap = document.createElement("span");
    wrap.className = "status-inline" + (mono ? " mono num" : "");
    const dot = document.createElement("span");
    dot.className = "dot " + dotClass;
    const txt = document.createElement("span");
    txt.textContent = text;
    wrap.appendChild(dot);
    wrap.appendChild(txt);
    return wrap;
  }

  function makeSubtleTag(text, mono) {
    const span = document.createElement("span");
    span.className = "tag-subtle" + (mono ? " mono" : "");
    span.textContent = text;
    return span;
  }

  function renderPoolBox(listEl, modeEl, poolKey, nodes, pinnedList) {
    const isPinned = Array.isArray(pinnedList) && pinnedList.length > 0;
    modeEl.replaceChildren(
      makeStatusChip(isPinned ? "手动固定" : "自动优选", isPinned ? "dot-warn" : "dot-ok", false)
    );

    poolResetButtons.forEach(function (btn) {
      if (btn.getAttribute("data-reset-pool") === poolKey) {
        btn.classList.toggle("hidden", !isPinned);
      }
    });

    if (!Array.isArray(nodes) || !nodes.length) {
      const empty = document.createElement("span");
      empty.className = "hint tiny";
      empty.textContent = "暂无活跃节点";
      listEl.replaceChildren(empty);
      return;
    }

    const chips = nodes.map(function (name) {
      const chip = document.createElement("span");
      chip.className = "node-chip mono";
      chip.textContent = name;
      return chip;
    });
    listEl.replaceChildren.apply(listEl, chips);
  }

  function formatProxyAddress(proxyHost, proxyPort) {
    const rawHost = (proxyHost || "").trim();
    const isWildcard = !rawHost || rawHost === "*" || rawHost === "0.0.0.0" || rawHost === "::";
    let host = isWildcard ? (window.location.hostname || "127.0.0.1") : rawHost;
    if (host.indexOf(":") !== -1 && host[0] !== "[") {
      host = "[" + host + "]";
    }
    return host + ":" + proxyPort;
  }

  function renderStatus(st) {
    currentProxyAddress = formatProxyAddress(st.proxyHost, st.proxyPort);
    proxyEndpointEl.textContent = currentProxyAddress;
    proxyUrlCode.textContent = "http://" + currentProxyAddress;

    if (fastestNodeCodeEl) {
      const fn = st.fastestNode;
      if (fn && fn.name) {
        const parts = [fn.name];
        if (fn.effectiveSpeedMbps > 0) {
          parts.push(fn.effectiveSpeedMbps.toFixed(1) + " Mbps");
        } else {
          parts.push("待测速");
        }
        if (fn.latencyMs > 0) {
          parts.push(fn.latencyMs + "ms");
        }
        fastestNodeCodeEl.textContent = parts.join(" · ");
      } else {
        fastestNodeCodeEl.textContent = "暂无可用节点";
      }
    }
    if (fastestMaintBadgeEl) {
      const sm = st.speedMaintenance || {};
      if (sm.speedTesting) {
        fastestMaintBadgeEl.replaceChildren(makeStatusChip("测速维护中...", "dot-warn", false));
      } else if (sm.active) {
        const dotCls = sm.stale ? "dot-warn" : "dot-ok";
        const label = "主动维护 · 每" + sm.intervalMinutes + "分" + (sm.stale ? " (待刷新)" : "");
        fastestMaintBadgeEl.replaceChildren(makeStatusChip(label, dotCls, false));
      } else {
        fastestMaintBadgeEl.replaceChildren(makeStatusChip("定期测速已关闭", "dot-idle", false));
      }
    }
    if (copyDownloadProxyBtn) {
      const dlPort = st.settings && st.settings.downloadProxyPort ? Number(st.settings.downloadProxyPort) : 0;
      if (dlPort > 0) {
        currentDownloadProxyAddress = formatProxyAddress(st.proxyHost, dlPort);
        copyDownloadProxyBtn.classList.remove("hidden");
        copyDownloadProxyBtn.textContent = "复制下载代理 :" + dlPort;
      } else {
        currentDownloadProxyAddress = "";
        copyDownloadProxyBtn.classList.add("hidden");
      }
    }

    const dlText = formatBytes(st.traffic.downloadRateBps) + "/s";
    const ulText = formatBytes(st.traffic.uploadRateBps) + "/s";
    dlRateEl.textContent = dlText;
    ulRateEl.textContent = ulText;
    miniDlRateEl.textContent = dlText;
    miniUlRateEl.textContent = ulText;
    dlTotalEl.textContent = formatBytes(st.traffic.downloadTotal);
    ulTotalEl.textContent = formatBytes(st.traffic.uploadTotal);
    activeConnsEl.textContent = String(st.traffic.activeConns || 0);

    const countsStr = (st.healthyCount || 0) + "/" + (st.nodeCount || 0);
    nodeCountsEl.textContent = countsStr;
    nodesHeaderCountEl.textContent = countsStr;
    navNodeCountEl.textContent = String(st.healthyCount || 0);

    dlHistory.push(Number(st.traffic.downloadRateBps || 0));
    if (dlHistory.length > maxSparkSamples) {
      dlHistory.shift();
    }
    renderSparkline(dlHistory);

    engineDot.classList.remove("dot-ok", "dot-warn", "dot-danger", "dot-idle");
    if (st.mihomoRunning) {
      engineDot.classList.add("dot-ok");
      engineBadge.textContent = "运行中";
    } else {
      engineDot.classList.add("dot-danger");
      engineBadge.textContent = "未就绪";
    }

    latencyButtons.forEach(function (btn) {
      if (!btn) return;
      btn.disabled = Boolean(st.latencyTesting);
      btn.textContent = st.latencyTesting ? "延迟检测中..." : "测延迟";
    });
    speedButtons.forEach(function (btn) {
      if (!btn) return;
      btn.disabled = Boolean(st.speedTesting);
      btn.textContent = st.speedTesting ? "测速中..." : (btn.id === "probe-speed-btn" ? "测带宽 + 流媒体解锁" : "测带宽 + 解锁");
    });
    refreshSubBtn.disabled = !st.subscription.hasUrl;
    if (copySubUrlBtn) {
      copySubUrlBtn.disabled = !st.subscription.url;
    }
    if (st.subscription && st.subscription.url && !subUrlLoaded && document.activeElement !== subUrlInput) {
      subUrlInput.value = st.subscription.url;
      subUrlLoaded = true;
    }

    if (st.subscription.updatedAt && st.nodeCount > 0) {
      const used = (st.subscription.upload || 0) + (st.subscription.download || 0);
      const total = st.subscription.total || 0;
      let metaText = "共 " + st.nodeCount + " 节点";
      if (st.subscription.maskedUrl) {
        metaText += " · " + st.subscription.maskedUrl;
      }
      subMetaEl.textContent = metaText;
      if (total > 0) {
        const pct = Math.max(0, Math.min(100, Math.round((used / total) * 100)));
        subQuotaTextEl.textContent = "已用 " + formatBytes(used) + " / " + formatBytes(total) + " (" + pct + "%)";
        subQuotaFillEl.style.width = pct + "%";
      } else {
        subQuotaTextEl.textContent = "累计流量 " + formatBytes(used);
        subQuotaFillEl.style.width = "0%";
      }
      subExpireTextEl.textContent = st.subscription.expire > 0 ? "到期: " + formatDate(st.subscription.expire) : "无到期限制";
      subUpdatedTextEl.textContent = "更新于 " + formatDate(st.subscription.updatedAt);
    } else {
      subMetaEl.textContent = "尚未导入订阅";
      subQuotaTextEl.textContent = "尚未获取到流量配额信息";
      subQuotaFillEl.style.width = "0%";
      subExpireTextEl.textContent = "--";
      subUpdatedTextEl.textContent = "--";
    }

    const currentMode = (st.routingMode || (st.settings && st.settings.routingMode) || "rule");
    routingModeBtns.forEach(function (btn) {
      btn.classList.toggle("active", btn.getAttribute("data-routing-mode") === currentMode);
    });
    if (routingModeInput && document.activeElement !== routingModeInput) {
      routingModeInput.value = currentMode;
    }

    if (st.settings) {
      kpiRegionEl.textContent = st.settings.preferredRegion || "HK";
      if (!settingsLoaded) {
        if (routingModeInput) {
          routingModeInput.value = currentMode;
        }
        prefRegionInput.value = st.settings.preferredRegion || "HK";
        videoPoolSizeInput.value = String(st.settings.videoPoolSize || 4);
        generalPoolSizeInput.value = String(st.settings.generalPoolSize || 6);
        autoRefreshHoursInput.value = String(st.settings.autoRefreshHours ?? 12);
        proxyHostInput.value = st.settings.proxyHost || st.proxyHost || "*";
        proxyPortInput.value = String(st.settings.proxyPort || st.proxyPort || 7890);
        if (downloadProxyPortInput) {
          downloadProxyPortInput.value = String(st.settings.downloadProxyPort ?? 0);
        }
        if (speedProbeIntervalInput) {
          speedProbeIntervalInput.value = String(st.settings.speedProbeIntervalMinutes ?? 30);
        }
        if (speedTestUrlsInput) {
          speedTestUrlsInput.value = Array.isArray(st.settings.speedTestUrls) ? st.settings.speedTestUrls.join(", ") : "";
        }
        proxyUserInput.value = st.settings.proxyUser || "";
        proxyPassInput.value = "";
        proxyPassInput.placeholder = st.settings.proxyPassSet ? "已设置密码（留空保持不变）" : "设置或修改代理密码";
        if (localSubnetsInput) {
          localSubnetsInput.value = Array.isArray(st.settings.localSubnets) ? st.settings.localSubnets.join(", ") : "";
        }
        settingsLoaded = true;
      }
    }

    const pools = st.pools || {};
    const overrides = st.poolOverrides || {};
    const vList = pools.videoPool || [];
    const sList = pools.streamingPool || [];
    const gList = pools.generalPool || [];

    poolSummaryEl.textContent = "视频池 " + vList.length + " 节点 · 流媒体池 " + sList.length + " 节点 · 日常粘性池 " + gList.length + " 节点";
    renderPoolBox(poolVideoListEl, poolVideoModeEl, "video", vList, overrides.video);
    renderPoolBox(poolStreamingListEl, poolStreamingModeEl, "streaming", sList, overrides.streaming);
    renderPoolBox(poolGeneralListEl, poolGeneralModeEl, "general", gList, overrides.general);

    renderTrafficBars(st.traffic.nodeStats || []);
  }

  function renderTrafficBars(stats) {
    if (!stats.length) {
      const empty = document.createElement("div");
      empty.className = "muted small";
      empty.textContent = "当前无活跃连接，将系统或浏览器代理设为 " + (currentProxyAddress || "127.0.0.1:7890") + " 后即可实时查看并行分布。";
      trafficBarsEl.replaceChildren(empty);
      return;
    }

    let maxVal = 1;
    let totalDL = 0;
    stats.forEach(function (item) {
      const dl = item.downloadBytes || 0;
      totalDL += dl;
      const score = (item.activeConns || 0) * 100000 + dl;
      if (score > maxVal) maxVal = score;
    });

    const items = stats.slice(0, 12).map(function (item) {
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

      const share = totalDL > 0 ? Math.round(((item.downloadBytes || 0) / totalDL) * 100) : 0;
      const meta = document.createElement("div");
      meta.className = "mono tiny muted num";
      meta.textContent = item.activeConns + " 连接 · " + formatBytes(item.downloadBytes) + " (" + share + "%)";

      row.appendChild(nameEl);
      row.appendChild(track);
      row.appendChild(meta);
      return row;
    });
    trafficBarsEl.replaceChildren.apply(trafficBarsEl, items);
  }

  function makePoolButton(label, poolKey, active, pinned, nodeName) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "pool-btn";
    if (pinned) {
      btn.classList.add("pinned");
      btn.title = "已手动固定到该池，点击取消固定";
      const dot = document.createElement("span");
      dot.className = "dot dot-warn";
      btn.appendChild(dot);
    } else if (active) {
      btn.classList.add("active");
      btn.title = "当前自动入选该池，点击手动固定";
      const dot = document.createElement("span");
      dot.className = "dot dot-ok";
      btn.appendChild(dot);
    } else {
      btn.title = "点击手动固定到该池";
    }
    const textNode = document.createElement("span");
    textNode.textContent = label;
    btn.appendChild(textNode);
    btn.addEventListener("click", function () {
      togglePoolPin(poolKey, nodeName);
    });
    return btn;
  }

  async function togglePoolPin(poolKey, nodeName) {
    const currentOverrides = (lastStatus && lastStatus.poolOverrides) || {};
    const existing = Array.isArray(currentOverrides[poolKey]) ? currentOverrides[poolKey].slice() : [];
    const idx = existing.indexOf(nodeName);
    let nextList;
    if (idx >= 0) {
      existing.splice(idx, 1);
      nextList = existing;
    } else {
      if (!existing.length && lastStatus && lastStatus.pools) {
        const poolField = poolKey + "Pool";
        const activeList = Array.isArray(lastStatus.pools[poolField]) ? lastStatus.pools[poolField] : [];
        nextList = activeList.indexOf(nodeName) >= 0 ? activeList.slice() : activeList.concat([nodeName]);
      } else {
        existing.push(nodeName);
        nextList = existing;
      }
    }

    const body = {};
    body[poolKey] = nextList;
    try {
      await api("/api/schedule/pools", {
        method: "POST",
        body: JSON.stringify(body)
      });
      showToast(idx >= 0 ? "已从手动固定池移除: " + nodeName : "已固定节点到并行池: " + nodeName, false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  function renderNodes() {
    const query = nodeSearchEl.value.trim().toLowerCase();
    const statusFilter = filterStatusEl.value;
    const sortBy = nodeSortEl.value;
    const overrides = (lastStatus && lastStatus.poolOverrides) || {};
    const pinSets = {
      video: new Set(overrides.video || []),
      streaming: new Set(overrides.streaming || []),
      general: new Set(overrides.general || [])
    };

    const filtered = allNodes.filter(function (n) {
      if (activeRegionFilter !== "ALL" && n.region !== activeRegionFilter) return false;
      if (statusFilter === "HEALTHY" && (n.disabled || n.latencyMs <= 0)) return false;
      if (statusFilter === "POOLS" && !n.inVideoPool && !n.inStreamingPool && !n.inGeneralPool) return false;
      if (statusFilter === "DISABLED" && !n.disabled) return false;
      if (query) {
        const hay = ((n.name || "") + " " + (n.type || "") + " " + (n.server || "")).toLowerCase();
        if (hay.indexOf(query) === -1) return false;
      }
      return true;
    });

    if (sortBy === "latency") {
      filtered.sort(function (a, b) {
        const al = a.latencyMs > 0 ? a.latencyMs : 999999;
        const bl = b.latencyMs > 0 ? b.latencyMs : 999999;
        return al - bl;
      });
    } else if (sortBy === "jitter") {
      filtered.sort(function (a, b) {
        const aj = a.latencyMs > 0 ? (a.latencyJitterMs || 0) : 999999;
        const bj = b.latencyMs > 0 ? (b.latencyJitterMs || 0) : 999999;
        return aj - bj;
      });
    } else if (sortBy === "speed") {
      filtered.sort(function (a, b) {
        return (b.speedMbps || 0) - (a.speedMbps || 0);
      });
    }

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
      const nameWrap = document.createElement("div");
      nameWrap.className = "node-name-cell";
      const titleSpan = document.createElement("span");
      titleSpan.textContent = n.name;
      if (n.isFastestDownload) {
        const titleRow = document.createElement("div");
        titleRow.className = "metric-pair";
        titleRow.appendChild(titleSpan);
        titleRow.appendChild(makeSubtleTag("最快下载", false));
        nameWrap.appendChild(titleRow);
      } else {
        nameWrap.appendChild(titleSpan);
      }
      const subSpan = document.createElement("span");
      subSpan.className = "node-sub mono";
      subSpan.textContent = (n.type || "unknown") + (n.server ? " · " + n.server : "");
      nameWrap.appendChild(titleSpan);
      nameWrap.appendChild(subSpan);
      nameTd.appendChild(nameWrap);

      const regionTd = document.createElement("td");
      regionTd.appendChild(makeSubtleTag(n.region || "OTHER", true));

      const poolsTd = document.createElement("td");
      if (n.disabled) {
        const dash = document.createElement("span");
        dash.className = "hint tiny";
        dash.textContent = "已禁用";
        poolsTd.appendChild(dash);
      } else {
        const pinGroup = document.createElement("div");
        pinGroup.className = "pool-pin-group";
        pinGroup.appendChild(makePoolButton("视频", "video", n.inVideoPool, pinSets.video.has(n.name), n.name));
        pinGroup.appendChild(makePoolButton("流媒体", "streaming", n.inStreamingPool, pinSets.streaming.has(n.name), n.name));
        pinGroup.appendChild(makePoolButton("日常", "general", n.inGeneralPool, pinSets.general.has(n.name), n.name));
        poolsTd.appendChild(pinGroup);
      }

      const latTd = document.createElement("td");
      const latWrap = document.createElement("div");
      latWrap.className = "metric-pair";
      if (n.latencyMs > 0) {
        const latDot = n.latencyMs < 150 ? "dot-ok" : "dot-warn";
        latWrap.appendChild(makeStatusChip(n.latencyMs + "ms", latDot, true));
        if (n.latencyJitterMs && n.latencyJitterMs > 0) {
          const jitter = Math.round(n.latencyJitterMs);
          const jitterDot = jitter > 300 ? "dot-danger" : (jitter > 120 ? "dot-warn" : "dot-ok");
          latWrap.appendChild(makeStatusChip("±" + jitter + "ms", jitterDot, true));
        }
      } else if (n.latencyMs < 0) {
        latWrap.appendChild(makeStatusChip("超时", "dot-danger", true));
      } else {
        latWrap.appendChild(makeStatusChip("未测", "dot-idle", false));
      }
      const realTotal = (n.realConnSuccess || 0) + (n.realConnFails || 0);
      if (realTotal > 0) {
        const failPct = Math.round(((n.realConnFails || 0) / realTotal) * 100);
        const okPct = 100 - failPct;
        const realDot = failPct >= 30 ? "dot-danger" : (failPct >= 10 ? "dot-warn" : "dot-ok");
        const realLabel = failPct >= 10 ? ("失败 " + failPct + "%") : ("真实 " + okPct + "%");
        const realChip = makeStatusChip(realLabel, realDot, true);
        const respNote = n.realRespEwma > 0 ? " · 真实响应 " + Math.round(n.realRespEwma) + "ms" : "";
        realChip.title = "真实连接: 成功 " + (n.realConnSuccess || 0) + " / 失败 " + (n.realConnFails || 0) + respNote;
        latWrap.appendChild(realChip);
      }
      latTd.appendChild(latWrap);

      const speedTd = document.createElement("td");
      speedTd.className = "mono num";
      speedTd.textContent = n.speedMbps > 0 ? n.speedMbps.toFixed(1) + " Mbps" : "-";

      const unlockTd = document.createElement("td");
      const unlockWrap = document.createElement("div");
      unlockWrap.className = "metric-pair";
      if (n.unlockNetflix) unlockWrap.appendChild(makeSubtleTag("NF", true));
      if (n.unlockDisney) unlockWrap.appendChild(makeSubtleTag("D+", true));
      if (!n.unlockNetflix && !n.unlockDisney) {
        const dash = document.createElement("span");
        dash.className = "hint";
        dash.textContent = "-";
        unlockWrap.appendChild(dash);
      }
      unlockTd.appendChild(unlockWrap);

      const actionTd = document.createElement("td");
      const toggleBtn = document.createElement("button");
      toggleBtn.type = "button";
      toggleBtn.className = "switch-btn" + (n.disabled ? "" : " enabled");
      const track = document.createElement("span");
      track.className = "switch-track";
      const label = document.createElement("span");
      label.textContent = n.disabled ? "已禁用" : "启用";
      toggleBtn.appendChild(track);
      toggleBtn.appendChild(label);
      toggleBtn.addEventListener("click", function () {
        toggleNode(n.name, !n.disabled);
      });
      actionTd.appendChild(toggleBtn);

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

  async function triggerLatencyProbe() {
    try {
      await api("/api/probe/latency", { method: "POST", body: "{}" });
      showToast("已启动全节点延迟检测", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  async function triggerSpeedProbe() {
    try {
      await api("/api/probe/speed", { method: "POST", body: "{}" });
      showToast("已启动带宽与流媒体解锁检测（约需 20~60 秒）", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  async function resetPool(poolName) {
    try {
      await api("/api/schedule/reset", {
        method: "POST",
        body: JSON.stringify({ pool: poolName })
      });
      showToast(poolName === "all" ? "已恢复全部节点池为自动优选" : "已恢复为自动优选", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  navItems.forEach(function (btn) {
    btn.addEventListener("click", function () {
      switchTab(btn.getAttribute("data-tab"));
    });
  });

  themeBtns.forEach(function (btn) {
    btn.addEventListener("click", function () {
      applyTheme(btn.getAttribute("data-theme-choice") || "auto");
    });
  });

  importModeBtns.forEach(function (btn) {
    btn.addEventListener("click", function () {
      const mode = btn.getAttribute("data-import-mode");
      importModeBtns.forEach(function (other) {
        other.classList.toggle("active", other === btn);
      });
      importUrlPane.classList.toggle("hidden", mode !== "url");
      importYamlPane.classList.toggle("hidden", mode !== "yaml");
    });
  });

  regionPills.forEach(function (btn) {
    btn.addEventListener("click", function () {
      activeRegionFilter = btn.getAttribute("data-region") || "ALL";
      regionPills.forEach(function (other) {
        other.classList.toggle("active", other === btn);
      });
      renderNodes();
    });
  });

  poolResetButtons.forEach(function (btn) {
    btn.addEventListener("click", function () {
      resetPool(btn.getAttribute("data-reset-pool") || "all");
    });
  });

  copyProxyBtn.addEventListener("click", function () {
    copyText(currentProxyAddress, "代理地址");
  });

  copyUrlBtn.addEventListener("click", function () {
    copyText("http://" + currentProxyAddress, "代理 URL");
  });

  copyShellBtn.addEventListener("click", function () {
    const cmd = "export https_proxy=http://" + currentProxyAddress + " http_proxy=http://" + currentProxyAddress;
    copyText(cmd, "终端环境变量");
  });

  if (copyFastestCurlBtn) {
    copyFastestCurlBtn.addEventListener("click", function () {
      const cmd = 'curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" "' + window.location.origin + '/api/nodes/fastest"';
      copyText(cmd, "最快节点 curl 命令");
    });
  }

  if (copyDownloadProxyBtn) {
    copyDownloadProxyBtn.addEventListener("click", function () {
      if (currentDownloadProxyAddress) {
        copyText("http://" + currentDownloadProxyAddress, "最快下载代理");
      }
    });
  }

  if (copySubUrlBtn) {
    copySubUrlBtn.addEventListener("click", function () {
      copyText(subUrlInput.value.trim(), "订阅链接");
    });
  }

  loginForm.addEventListener("submit", async function (e) {
    e.preventDefault();
    try {
      const res = await api("/api/login", {
        method: "POST",
        body: JSON.stringify({ token: tokenInput.value })
      });
      tokenInput.value = "";
      setLoggedIn(res.csrfToken || "", false);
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
      subUrlLoaded = false;
      showToast("导入成功，共 " + res.nodeCount + " 个有效节点，正在自动测延迟", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  refreshSubBtn.addEventListener("click", async function () {
    try {
      const res = await api("/api/subscription/refresh", { method: "POST", body: "{}" });
      subUrlLoaded = false;
      showToast("订阅更新成功，共 " + res.nodeCount + " 个节点", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  latencyButtons.forEach(function (btn) {
    if (btn) btn.addEventListener("click", triggerLatencyProbe);
  });

  speedButtons.forEach(function (btn) {
    if (btn) btn.addEventListener("click", triggerSpeedProbe);
  });

  rebalanceBtn.addEventListener("click", async function () {
    try {
      await api("/api/schedule/rebalance", { method: "POST", body: "{}" });
      showToast("已重新平衡并热更新三池规则", false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  });

  resetAllOverridesBtn.addEventListener("click", function () {
    resetPool("all");
  });

  settingsForm.addEventListener("submit", async function (e) {
    e.preventDefault();
    const rawSubnets = localSubnetsInput ? localSubnetsInput.value : "";
    const parsedSubnets = rawSubnets.split(/[\s,，]+/).map(function (s) {
      return s.trim();
    }).filter(Boolean);
    const rawSpeedUrls = speedTestUrlsInput ? speedTestUrlsInput.value : "";
    const parsedSpeedUrls = rawSpeedUrls.split(/[\s,，]+/).map(function (s) {
      return s.trim();
    }).filter(Boolean);
    try {
      await api("/api/settings", {
        method: "POST",
        body: JSON.stringify({
          routingMode: routingModeInput ? routingModeInput.value : "rule",
          localSubnets: parsedSubnets,
          preferredRegion: prefRegionInput.value,
          videoPoolSize: Number(videoPoolSizeInput.value),
          generalPoolSize: Number(generalPoolSizeInput.value),
          autoRefreshHours: Number(autoRefreshHoursInput.value),
          proxyHost: proxyHostInput.value.trim(),
          proxyPort: Number(proxyPortInput.value),
          downloadProxyPort: downloadProxyPortInput ? Number(downloadProxyPortInput.value || 0) : 0,
          speedProbeIntervalMinutes: speedProbeIntervalInput ? Number(speedProbeIntervalInput.value || 0) : 30,
          speedTestUrls: parsedSpeedUrls,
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

  function suggestRuleDomain(host) {
    const clean = (host || "").trim().toLowerCase();
    if (!clean) return "";
    if (/^\d+\.\d+\.\d+\.\d+$/.test(clean) || clean.indexOf(":") !== -1) {
      return clean;
    }
    const parts = clean.split(".").filter(Boolean);
    if (parts.length <= 2) {
      return clean;
    }
    const twoLevelSuffixes = new Set([
      "com.cn", "net.cn", "org.cn", "gov.cn", "edu.cn",
      "co.uk", "co.jp", "com.hk", "com.tw"
    ]);
    const lastTwo = parts.slice(-2).join(".");
    if (twoLevelSuffixes.has(lastTwo) && parts.length >= 3) {
      return parts.slice(-3).join(".");
    }
    return lastTwo;
  }

  function renderRules() {
    if (!rulesTbody || !rulesCountEl) return;
    rulesCountEl.textContent = String(customRules.length);

    if (!customRules.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.setAttribute("colspan", "4");
      td.className = "muted";
      td.textContent = "暂无自定义域名规则，可在下方实时日志一键添加或手动输入。";
      tr.appendChild(td);
      rulesTbody.replaceChildren(tr);
      return;
    }

    const rows = customRules.map(function (r) {
      const tr = document.createElement("tr");

      const typeTd = document.createElement("td");
      typeTd.appendChild(makeSubtleTag(r.type, true));

      const valTd = document.createElement("td");
      valTd.className = "mono";
      valTd.textContent = r.value;

      const targetTd = document.createElement("td");
      const targetDot = r.target === "direct" ? "dot-idle" : (r.target === "video" ? "dot-ok" : "dot-warn");
      targetTd.appendChild(makeStatusChip(ruleTargetLabels[r.target] || r.target, targetDot, false));

      const actTd = document.createElement("td");
      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "btn btn-ghost btn-xs";
      delBtn.textContent = "删除";
      delBtn.addEventListener("click", function () {
        deleteCustomRule(r.type, r.value);
      });
      actTd.appendChild(delBtn);

      tr.appendChild(typeTd);
      tr.appendChild(valTd);
      tr.appendChild(targetTd);
      tr.appendChild(actTd);
      return tr;
    });
    rulesTbody.replaceChildren.apply(rulesTbody, rows);
  }

  function renderConnections() {
    if (!connsTbody || !connsCountEl) return;
    const query = (connSearchEl ? connSearchEl.value : "").trim().toLowerCase();

    const filtered = allConnections.filter(function (c) {
      if (connFilterMode === "direct" && !c.direct) return false;
      if (connFilterMode === "proxy" && c.direct) return false;
      if (query) {
        const hay = [
          c.sourceIp || "",
          c.host || "",
          c.destinationIp || "",
          c.rule || "",
          c.rulePayload || "",
          c.outbound || ""
        ].join(" ").toLowerCase();
        if (hay.indexOf(query) === -1) return false;
      }
      return true;
    });

    connsCountEl.textContent = String(filtered.length);

    if (!filtered.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.setAttribute("colspan", "5");
      td.className = "muted";
      td.textContent = "暂无匹配连接记录";
      tr.appendChild(td);
      connsTbody.replaceChildren(tr);
      return;
    }

    const rows = filtered.map(function (c) {
      const tr = document.createElement("tr");

      const hostTd = document.createElement("td");
      const hostWrap = document.createElement("div");
      hostWrap.className = "node-name-cell";
      const mainHost = document.createElement("span");
      mainHost.className = "mono";
      mainHost.textContent = c.host || c.destinationIp || "--";
      const subHost = document.createElement("span");
      subHost.className = "node-sub mono";
      const srcPart = c.sourceIp ? c.sourceIp + " · " : "";
      const portPart = c.destinationPort ? ":" + c.destinationPort : "";
      const netPart = c.network ? c.network.toUpperCase() + " · " : "";
      subHost.textContent = srcPart + netPart + (c.destinationIp || "") + portPart + " · " + formatDate(c.lastSeen);
      hostWrap.appendChild(mainHost);
      hostWrap.appendChild(subHost);
      hostTd.appendChild(hostWrap);

      const ruleTd = document.createElement("td");
      const ruleText = c.rulePayload ? (c.rule + " (" + c.rulePayload + ")") : (c.rule || "-");
      ruleTd.appendChild(makeSubtleTag(ruleText, true));

      const outTd = document.createElement("td");
      const outDot = c.direct ? "dot-idle" : (c.active ? "dot-ok" : "dot-warn");
      const chainText = (Array.isArray(c.chains) && c.chains.length) ? c.chains.join(" → ") : (c.outbound || "DIRECT");
      outTd.appendChild(makeStatusChip(chainText, outDot, false));

      const trafficTd = document.createElement("td");
      trafficTd.className = "mono tiny num muted";
      trafficTd.textContent = "↓ " + formatBytes(c.downloadBytes) + " / ↑ " + formatBytes(c.uploadBytes);

      const actTd = document.createElement("td");
      const hostName = (c.host || "").trim();
      const isValidDomain = hostName && !/^\d+\.\d+\.\d+\.\d+$/.test(hostName) && hostName.indexOf(":") === -1;
      if (isValidDomain) {
        const domainVal = suggestRuleDomain(hostName);
        const btnGroup = document.createElement("div");
        btnGroup.className = "pool-pin-group";

        const addVideoBtn = document.createElement("button");
        addVideoBtn.type = "button";
        addVideoBtn.className = "btn btn-ghost btn-xs";
        addVideoBtn.textContent = "+视频代理";
        addVideoBtn.title = "添加 DOMAIN-SUFFIX," + domainVal + " -> 视频高速并行";
        addVideoBtn.addEventListener("click", function () {
          addCustomRule("DOMAIN-SUFFIX", domainVal, "video");
        });

        const addGeneralBtn = document.createElement("button");
        addGeneralBtn.type = "button";
        addGeneralBtn.className = "btn btn-ghost btn-xs";
        addGeneralBtn.textContent = "+日常代理";
        addGeneralBtn.title = "添加 DOMAIN-SUFFIX," + domainVal + " -> 日常粘性并行";
        addGeneralBtn.addEventListener("click", function () {
          addCustomRule("DOMAIN-SUFFIX", domainVal, "general");
        });

        const addDirectBtn = document.createElement("button");
        addDirectBtn.type = "button";
        addDirectBtn.className = "btn btn-ghost btn-xs";
        addDirectBtn.textContent = "+直连";
        addDirectBtn.title = "添加 DOMAIN-SUFFIX," + domainVal + " -> DIRECT";
        addDirectBtn.addEventListener("click", function () {
          addCustomRule("DOMAIN-SUFFIX", domainVal, "direct");
        });

        btnGroup.appendChild(addVideoBtn);
        btnGroup.appendChild(addGeneralBtn);
        btnGroup.appendChild(addDirectBtn);
        actTd.appendChild(btnGroup);
      } else {
        const dash = document.createElement("span");
        dash.className = "hint tiny";
        dash.textContent = "纯 IP 连接";
        actTd.appendChild(dash);
      }

      tr.appendChild(hostTd);
      tr.appendChild(ruleTd);
      tr.appendChild(outTd);
      tr.appendChild(trafficTd);
      tr.appendChild(actTd);
      return tr;
    });
    connsTbody.replaceChildren.apply(connsTbody, rows);
  }

  async function addCustomRule(type, value, target) {
    try {
      const res = await api("/api/rules/add", {
        method: "POST",
        body: JSON.stringify({ type: type, value: value, target: target })
      });
      customRules = Array.isArray(res.rules) ? res.rules : [];
      renderRules();
      showToast("已添加规则并热重载: " + value + " → " + (ruleTargetLabels[target] || target), false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  async function deleteCustomRule(type, value) {
    try {
      const res = await api("/api/rules/delete", {
        method: "POST",
        body: JSON.stringify({ type: type, value: value })
      });
      customRules = Array.isArray(res.rules) ? res.rules : [];
      renderRules();
      showToast("已删除规则并热重载: " + value, false);
      await refreshAll();
    } catch (err) {
      showToast(err.message, true);
    }
  }

  nodeSearchEl.addEventListener("input", renderNodes);
  filterStatusEl.addEventListener("change", renderNodes);
  nodeSortEl.addEventListener("change", renderNodes);

  if (ruleForm) {
    ruleForm.addEventListener("submit", async function (e) {
      e.preventDefault();
      const val = ruleValueInput.value.trim();
      if (!val) {
        showToast("请输入域名或关键词", true);
        return;
      }
      await addCustomRule(ruleTypeInput.value, val, ruleTargetInput.value);
      ruleValueInput.value = "";
    });
  }

  connFilterBtns.forEach(function (btn) {
    btn.addEventListener("click", function () {
      connFilterMode = btn.getAttribute("data-conn-filter") || "all";
      connFilterBtns.forEach(function (other) {
        other.classList.toggle("active", other === btn);
      });
      renderConnections();
    });
  });

  if (connPauseBtn) {
    connPauseBtn.addEventListener("click", function () {
      connPaused = !connPaused;
      connPauseBtn.textContent = connPaused ? "恢复刷新" : "暂停刷新";
      if (!connPaused) {
        refreshAll();
      }
    });
  }

  if (connSearchEl) {
    connSearchEl.addEventListener("input", renderConnections);
  }

  routingModeBtns.forEach(function (btn) {
    btn.addEventListener("click", async function () {
      const mode = btn.getAttribute("data-routing-mode") || "rule";
      try {
        await api("/api/mode", {
          method: "POST",
          body: JSON.stringify({ routingMode: mode })
        });
        settingsLoaded = false;
        showToast(mode === "global" ? "已切换为全局模式（仅本地与 10.10.10.x 直连）" : "已切换为规则模式（本地与国内直连）", false);
        await refreshAll();
      } catch (err) {
        showToast(err.message, true);
      }
    });
  });

  checkSession();
})();
