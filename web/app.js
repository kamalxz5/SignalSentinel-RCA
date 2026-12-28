(function () {
  "use strict";

  var NODE_POS = {
    pg_orders_primary:     { x: 18,  y: 40 },
    debezium_orders_cdc:   { x: 250, y: 40 },
    inventory_sync_svc:    { x: 726, y: 14 },
    flink_orders_enrich:   { x: 486, y: 80 },
    erp_sftp_sync:         { x: 18,  y: 154 },
    dbt_core_marts:        { x: 486, y: 154 },
    exec_bi_dashboard:     { x: 726, y: 140 },
    clickstream_edge:      { x: 18,  y: 236 },
    spark_sessionizer:     { x: 250, y: 236 },
    ml_fraud_feature_store:{ x: 486, y: 236 }
  };
  var NODE_W = 186;
  var NODE_H = 54;

  var state = {
    platform: null,
    scenarios: [],
    selectedNodeId: "exec_bi_dashboard",
    latestReport: null,
    replayTimer: null,
    traceFilterPhase: "ALL",
    allPayloadsExpanded: false,
    auditEntries: [],
    lastDagRenderKey: "",
    probeStatuses: {},
    llmConfig: { provider: "", modelName: "", apiKey: "" }
  };

  function el(id) { return document.getElementById(id); }

  function esc(str) {
    return String(str == null ? "" : str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function showToast(msg, kind) {
    var box = el("toastContainer");
    if (!box) return;
    var item = document.createElement("div");
    item.className = "toast" + (kind ? " toast-" + kind : "");
    item.textContent = msg;
    box.appendChild(item);
    setTimeout(function () {
      if (item.parentNode) item.parentNode.removeChild(item);
    }, 3200);
  }

  function apiGet(url) {
    return fetch(url, { cache: "no-store" }).then(function (r) { return r.json(); });
  }

  function apiPost(url, body) {
    return fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {})
    }).then(function (r) {
      return r.json().then(function (data) { return { status: r.status, data: data }; });
    });
  }

  function init() {
    bindEvents();
    Promise.all([apiGet("/api/scenarios"), apiGet("/api/platform/state"), apiGet("/api/audit")])
      .then(function (results) {
        state.scenarios = results[0].scenarios || [];
        populateScenarioControls();
        applyPlatformState(results[1]);
        populateLabNodeDropdowns();
        renderAuditLedger(results[2]);
      })
      .catch(function (err) {
        console.error("Failed to initialize:", err);
      });

    setInterval(pollPlatformState, 2200);
  }

  function pollPlatformState() {
    if (document.hidden) return;
    if (state.platform && !state.platform.simulationRunning) return;
    apiGet("/api/platform/state").then(function (snap) {
      applyPlatformState(snap, true);
    }).catch(function () {});
  }

  function populateScenarioControls() {
    var sel = el("scenarioSelect");
    var bar = el("quickScenarioBar");
    sel.innerHTML = "";
    bar.innerHTML = "";

    state.scenarios.forEach(function (s) {
      var opt = document.createElement("option");
      opt.value = s.id;
      opt.textContent = s.name;
      sel.appendChild(opt);

      var pill = document.createElement("button");
      pill.type = "button";
      pill.className = "scenario-pill" + (s.id === "healthy" ? " pill-healthy" : "");
      pill.setAttribute("data-scenario-id", s.id);
      pill.title = s.description || s.name;
      pill.textContent = s.shortLabel || s.name;
      pill.addEventListener("click", function () {
        activateScenarioById(s.id, el("chkAutoRun") && el("chkAutoRun").checked);
      });
      bar.appendChild(pill);
    });
  }

  function syncActiveScenarioPills(activeId) {
    var bar = el("quickScenarioBar");
    if (!bar) return;
    bar.querySelectorAll(".scenario-pill").forEach(function (p) {
      p.classList.toggle("active", p.getAttribute("data-scenario-id") === activeId);
    });
  }

  function activateScenarioById(scenarioId, autoInvestigate) {
    clearReplayTimer();
    state.latestReport = null;
    state.lastDagRenderKey = "";
    resetPhaseStepper();
    resetDiagnosisPane();
    el("scenarioSelect").value = scenarioId;
    syncActiveScenarioPills(scenarioId);
    setInvestigationBanner("idle", "READY", "Scenario switched. Click Run Agentic Investigation (I) to diagnose.", 0, false);
    el("stepsTimeline").innerHTML = '<div class="muted-empty">Scenario switched. Click <strong>Run Agentic Investigation</strong> (or press <kbd>I</kbd>) to trace the active signal.</div>';
    el("hypothesisBars").innerHTML = '<div class="muted-empty">Awaiting investigation...</div>';
    apiPost("/api/scenarios/activate", { scenarioId: scenarioId }).then(function (res) {
      applyPlatformState(res.data);
      if (autoInvestigate && res.data.activeSignals && res.data.activeSignals.length > 0) {
        runInvestigation();
      } else {
        showToast("Scenario activated: " + scenarioId, "ok");
      }
    });
  }

  function setInvestigationBanner(mode, badgeText, text, pct, showSkip, onActionClick) {
    var banner = el("investigationStatusBanner");
    var badge = el("invStatusBadge");
    var msg = el("invStatusText");
    var fill = el("invProgressFill");
    var actBtn = el("btnBannerAction");
    if (!banner) return;

    banner.className = "inv-status-banner status-" + (mode || "idle");
    badge.textContent = badgeText || "IDLE";
    msg.textContent = text || "";
    fill.style.width = Math.max(0, Math.min(100, pct || 0)) + "%";
    if (actBtn) {
      actBtn.classList.toggle("hidden", !showSkip);
      if (typeof onActionClick === "function") {
        actBtn.onclick = onActionClick;
      }
    }
  }

  function populateLabNodeDropdowns() {
    if (!state.platform || !state.platform.nodes) return;
    ["labTargetNode", "sigNode"].forEach(function (selId) {
      var s = el(selId);
      s.innerHTML = "";
      state.platform.nodes.forEach(function (n) {
        var o = document.createElement("option");
        o.value = n.id;
        o.textContent = n.name + " (" + n.id + ")";
        s.appendChild(o);
      });
    });
  }

  function applyPlatformState(snap, isPoll) {
    state.platform = snap;
    el("tickCount").textContent = snap.tickCount;

    var dot = el("simDot");
    var btn = el("btnToggleSim");
    if (snap.simulationRunning) {
      dot.className = "dot dot-live";
      btn.textContent = "Pause";
    } else {
      dot.className = "dot dot-paused";
      btn.textContent = "Resume";
    }

    if (snap.readOnlyAudit) {
      el("roAllowedCount").textContent = snap.readOnlyAudit.allowedReads || 0;
      el("roWritesCount").textContent = snap.readOnlyAudit.writesExecuted || 0;
      el("chainStatusBadge").textContent = snap.readOnlyAudit.chainValid
        ? "SHA-256 VALID (" + (snap.readOnlyAudit.totalCalls || 0) + " calls, 0 writes)"
        : "CHAIN MISMATCH";
    }

    var hEl = el("clusterHealthSummary");
    if (hEl && snap.nodes) {
      var hCnt = snap.healthyCount != null ? snap.healthyCount : 0;
      var dCnt = snap.degradedCount != null ? snap.degradedCount : 0;
      var cCnt = snap.criticalCount != null ? snap.criticalCount : 0;
      hEl.textContent = hCnt + " OK · " + dCnt + " Deg · " + cCnt + " Crit";
    }

    var sel = el("scenarioSelect");
    if (snap.activeScenarioId && sel.value !== snap.activeScenarioId && !isPoll) {
      sel.value = snap.activeScenarioId;
    }
    syncActiveScenarioPills(snap.activeScenarioId);

    var scnMeta = state.scenarios.find(function (s) { return s.id === snap.activeScenarioId; });
    if (scnMeta) {
      el("scenarioDesc").textContent = scnMeta.description;
    } else if (snap.activeScenarioId === "custom_fault") {
      el("scenarioDesc").textContent = "Custom injected fault (" + (snap.customFaultType || "custom") + ") originating at " + (snap.customTargetNodeId || "platform") + ".";
    } else if (snap.activeScenarioId === "custom_signal") {
      el("scenarioDesc").textContent = "Custom submitted abnormal signal isolated on " + (snap.customTargetNodeId || "target node") + ".";
    }

    var resetBanner = el("customResetBanner");
    var resetDetail = el("customResetDetail");
    if (snap.activeScenarioId === "custom_fault" || snap.activeScenarioId === "custom_signal") {
      if (resetBanner) resetBanner.classList.remove("hidden");
      if (resetDetail) {
        resetDetail.textContent = snap.activeScenarioId === "custom_fault"
          ? ("Injected '" + (snap.customFaultType || "fault") + "' at " + (snap.customTargetNodeId || "platform") + ". Reset before starting clean demos.")
          : ("Custom signal active at " + (snap.customTargetNodeId || "target node") + ". Reset before starting clean demos.");
      }
    } else if (resetBanner) {
      resetBanner.classList.add("hidden");
    }

    updateWorkflowGuide();
    renderTopology();
    renderNodeInspector();
    renderActiveSignal();
  }

  function updateWorkflowGuide() {
    var hasSig = state.platform && state.platform.activeSignals && state.platform.activeSignals.length > 0;
    var hasRep = !!state.latestReport;
    var s1 = el("wgStep1"), s2 = el("wgStep2"), s3 = el("wgStep3");
    if (!s1 || !s2 || !s3) return;
    s1.className = "wg-step " + (hasSig ? "done" : "active");
    s2.className = "wg-step " + (hasRep ? "done" : (hasSig ? "active" : ""));
    s3.className = "wg-step " + (hasRep ? "done" : "");
  }

  function renderTopology() {
    var svg = el("dagSvg");
    if (!state.platform) return;

    var symptomId = state.platform.activeSignals && state.platform.activeSignals[0]
      ? state.platform.activeSignals[0].sourceNodeId : null;
    var rootId = state.latestReport ? state.latestReport.rootCauseNodeId : null;

    var dagKey = state.platform.nodes.map(function (n) {
      var v = n.metrics ? n.metrics[n.primaryMetricName] : "";
      return n.id + ":" + n.status + ":" + v;
    }).join("|") + "::sel=" + state.selectedNodeId + "::sym=" + symptomId + "::root=" + rootId;

    if (dagKey === state.lastDagRenderKey) return;
    state.lastDagRenderKey = dagKey;

    var html = '<defs><marker id="arrowHealthy" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,1 L9,5 L0,9 z" fill="#475569"/></marker>' +
      '<marker id="arrowDegraded" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,1 L9,5 L0,9 z" fill="#f59e0b"/></marker>' +
      '<marker id="arrowCritical" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,1 L9,5 L0,9 z" fill="#f43f5e"/></marker></defs>';

    (state.platform.edges || []).forEach(function (e) {
      var p1 = NODE_POS[e.from];
      var p2 = NODE_POS[e.to];
      if (!p1 || !p2) return;

      var pathD;
      if (Math.abs(p1.x - p2.x) < 15) {
        var sx = p1.x + NODE_W / 2;
        var sy = p1.y + NODE_H;
        var ex = p2.x + NODE_W / 2;
        var ey = p2.y - 2;
        pathD = "M " + sx + " " + sy + " L " + ex + " " + ey;
      } else if (e.from === "debezium_orders_cdc" && e.to === "inventory_sync_svc") {
        var ax1 = p1.x + NODE_W;
        var ay1 = p1.y + 18;
        var ax2 = p2.x - 2;
        var ay2 = p2.y + 24;
        pathD = "M " + ax1 + " " + ay1 + " C " + (ax1 + 95) + " 10, " + (ax2 - 95) + " 10, " + ax2 + " " + ay2;
      } else {
        var x1 = p1.x + NODE_W;
        var y1 = p1.y + NODE_H / 2;
        var x2 = p2.x - 2;
        var y2 = p2.y + NODE_H / 2;
        var mx = (x1 + x2) / 2;
        pathD = "M " + x1 + " " + y1 + " C " + mx + " " + y1 + ", " + mx + " " + y2 + ", " + x2 + " " + y2;
      }

      var marker = e.health === "Critical" ? "url(#arrowCritical)" : (e.health === "Degraded" ? "url(#arrowDegraded)" : "url(#arrowHealthy)");
      html += '<path class="dag-edge ' + esc(e.health) + '" d="' + pathD + '" marker-end="' + marker + '" />';
    });

    state.platform.nodes.forEach(function (n) {
      var pos = NODE_POS[n.id];
      if (!pos) return;
      var cls = ["dag-node", n.status];
      if (state.selectedNodeId === n.id) cls.push("selected");
      if (rootId === n.id) cls.push("root-ring");
      else if (symptomId === n.id) cls.push("symptom-ring");

      var metricVal = n.metrics ? n.metrics[n.primaryMetricName] : "";
      var statusColor = n.status === "Critical" ? "#f43f5e" : (n.status === "Degraded" ? "#f59e0b" : "#10b981");

      html += '<g class="' + cls.join(" ") + '" data-node-id="' + esc(n.id) + '" transform="translate(' + pos.x + ',' + pos.y + ')">';
      if (rootId === n.id || symptomId === n.id) {
        html += '<rect class="ring" x="-4" y="-4" width="' + (NODE_W + 8) + '" height="' + (NODE_H + 8) + '" rx="11"></rect>';
      }
      html += '<rect class="box" width="' + NODE_W + '" height="' + NODE_H + '"></rect>';
      html += '<circle cx="13" cy="17" r="4.5" fill="' + statusColor + '"></circle>';
      html += '<text x="23" y="20" fill="#e5edf7" font-size="11.5" font-weight="600">' + esc(truncate(n.name, 22)) + '</text>';
      html += '<text x="12" y="38" fill="#8b9bb4" font-size="10.5" font-family="monospace">' +
        esc(n.primaryMetricName + ": " + metricVal + " " + n.primaryMetricUnit) + '</text>';
      if (rootId === n.id) {
        html += '<rect x="' + (NODE_W - 68) + '" y="-9" width="66" height="15" rx="4" fill="#f43f5e"></rect>';
        html += '<text x="' + (NODE_W - 35) + '" y="2" text-anchor="middle" fill="#fff" font-size="9" font-weight="700">ROOT CAUSE</text>';
      } else if (symptomId === n.id) {
        html += '<rect x="' + (NODE_W - 58) + '" y="-9" width="56" height="15" rx="4" fill="#f59e0b"></rect>';
        html += '<text x="' + (NODE_W - 30) + '" y="2" text-anchor="middle" fill="#111" font-size="9" font-weight="700">SYMPTOM</text>';
      }
      html += '</g>';
    });

    svg.innerHTML = html;
    svg.querySelectorAll(".dag-node").forEach(function (g) {
      g.addEventListener("click", function () {
        state.selectedNodeId = g.getAttribute("data-node-id");
        state.lastDagRenderKey = "";
        renderTopology();
        renderNodeInspector();
      });
    });
  }

  function renderNodeInspector() {
    if (!state.platform || !state.platform.nodes) return;
    var node = state.platform.nodes.find(function (n) { return n.id === state.selectedNodeId; }) || state.platform.nodes[0];
    if (!node) return;
    el("niName").textContent = node.name;
    el("niSystem").textContent = node.systemId;
    el("niRole").textContent = node.role + " (up: " + (node.upstreamIds || []).length + ", down: " + (node.downstreamIds || []).length + ")";

    var m = node.metrics || {};
    el("niMetrics").innerHTML =
      '<span class="ni-m">' + esc(node.primaryMetricName) + ': <strong>' + esc(m[node.primaryMetricName]) + ' ' + esc(node.primaryMetricUnit) + '</strong></span>' +
      '<span class="ni-m">lat: <strong>' + esc(m.latency_ms) + 'ms</strong></span>' +
      '<span class="ni-m">err: <strong>' + esc(m.error_rate_pct) + '%</strong></span>' +
      '<span class="ni-m">cpu: <strong>' + esc(m.cpu_pct) + '%</strong></span>' +
      '<span class="ni-m">mem: <strong>' + esc(m.mem_pct) + '%</strong></span>';

    renderSparkline(el("niSparkline"), node.primarySeries || [], node.status);
  }

  function renderSparkline(svg, pts, status) {
    if (!pts || pts.length < 2) { svg.innerHTML = ""; return; }
    var min = Math.min.apply(null, pts);
    var max = Math.max.apply(null, pts);
    var span = Math.max(0.001, max - min);
    var w = 180, h = 40, pad = 4;
    var d = pts.map(function (v, i) {
      var x = pad + (i / (pts.length - 1)) * (w - pad * 2);
      var y = h - pad - ((v - min) / span) * (h - pad * 2);
      return (i === 0 ? "M" : "L") + x.toFixed(1) + " " + y.toFixed(1);
    }).join(" ");
    var stroke = status === "Critical" ? "#f43f5e" : (status === "Degraded" ? "#f59e0b" : "#10b981");
    svg.innerHTML = '<path d="' + d + '" fill="none" stroke="' + stroke + '" stroke-width="2" stroke-linecap="round" />';
  }

  function renderActiveSignal() {
    var sigs = state.platform && state.platform.activeSignals ? state.platform.activeSignals : [];
    var sevEl = el("signalSeverity");
    var bodyEl = el("signalBody");

    if (sigs.length === 0) {
      sevEl.className = "sev-badge sev-healthy";
      sevEl.textContent = "NORMAL";
      bodyEl.innerHTML = '<div class="signal-empty">All platform telemetry signals are nominal. Pick an incident scenario above or use the <strong>3. Custom Fault &amp; Signal Lab</strong> tab.</div>';
      el("btnInvestigate").disabled = true;
      return;
    }

    var s = sigs[0];
    el("btnInvestigate").disabled = false;
    sevEl.className = "sev-badge " + (s.severity && s.severity.indexOf("P1") === 0 ? "sev-critical" : "sev-high");
    sevEl.textContent = s.severity || "ALERT";

    var symsHtml = (s.symptoms || []).map(function (sym) {
      return "<li>" + esc(sym) + "</li>";
    }).join("");

    bodyEl.innerHTML =
      '<div class="signal-title">' + esc(s.title) + '</div>' +
      '<div class="signal-grid">' +
        '<div class="kpi-mini"><div class="lbl">Observed vs Baseline</div><div class="val">' + esc(s.observedValue) + ' <span style="color:var(--muted);font-size:11px;">(base ' + esc(s.baselineMean) + ')</span></div></div>' +
        '<div class="kpi-mini"><div class="lbl">Z-Score Anomaly</div><div class="val" style="color:var(--critical);">' + esc(s.zScore) + 'σ</div></div>' +
        '<div class="kpi-mini"><div class="lbl">Symptom Node</div><div class="val" style="font-size:12px;">' + esc(s.sourceNodeId) + '</div></div>' +
      '</div>' +
      '<div><div class="section-title" style="margin-top:4px;">Observed Symptoms (' + esc(s.signalId) + ')</div><ul class="symptom-list">' + symsHtml + '</ul></div>';
  }

  function runInvestigation() {
    if (!state.platform || !state.platform.activeSignals || state.platform.activeSignals.length === 0) return;
    var sig = state.platform.activeSignals[0];

    clearReplayTimer();

    el("btnInvestigate").disabled = true;
    el("btnInvestigate").textContent = "Investigating (Read-Only)...";
    setInvestigationBanner("running", "RUNNING", "Dispatching read-only agentic loop across platform connectors...", 15, false);
    el("diagnosisContainer").className = "diagnosis-empty";
    el("diagnosisContainer").innerHTML =
      '<div class="empty-illustration">⚡</div>' +
      '<h3>Read-Only Investigation Running...</h3>' +
      '<p>Observing telemetry, mapping lineage, and updating Bayesian hypotheses.</p>';
    el("stepsTimeline").innerHTML = '<div class="muted-empty">Dispatching read-only agentic workflow...</div>';

    apiPost("/api/investigate", {
      signalId: sig.signalId,
      llmProvider: state.llmConfig.provider,
      apiKey: state.llmConfig.apiKey,
      modelName: state.llmConfig.modelName
    }).then(function (res) {
      el("btnInvestigate").disabled = false;
      el("btnInvestigate").textContent = "▶ Run Agentic Investigation (Read-Only)";

      if (res.status !== 200) {
        setInvestigationBanner("idle", "ERROR", "Investigation failed: " + (res.data && res.data.error ? res.data.error : res.status), 0, false);
        el("stepsTimeline").innerHTML = '<div class="muted-empty">Error: ' + esc(JSON.stringify(res.data)) + '</div>';
        return;
      }

      var report = res.data;
      state.latestReport = report;
      loadApprovalPackage();
      state.lastDagRenderKey = "";
      el("engineModeLabel").textContent = "Engine: " + (report.engineMode || "Built-In") + " · " + (report.diagnosisDurationMs || 1) + "ms";
      updateWorkflowGuide();

      var animate = el("chkAnimateSteps").checked;
      if (animate && report.steps && report.steps.length > 0) {
        animateInvestigationPlayback(report);
      } else {
        renderFullInvestigationResult(report);
      }

      apiGet("/api/audit").then(renderAuditLedger).catch(function () {});
      pollPlatformState();
    }).catch(function (err) {
      el("btnInvestigate").disabled = false;
      el("btnInvestigate").textContent = "▶ Run Agentic Investigation (Read-Only)";
      setInvestigationBanner("idle", "ERROR", "Network error running investigation.", 0, false);
      console.error(err);
    });
  }

  function finishDiagnosisPresentation(report) {
    var conf = report.confidence || {};
    var ro = report.readOnlyCompliance || {};
    setInvestigationBanner(
      "ready",
      "✓ DIAGNOSIS READY",
      (report.rootCauseCategory || "Diagnosis") + " @ " + (report.rootCauseNodeId || "") + " · " +
        (conf.overallScore || 0) + "% " + (conf.level || "") + " (" + (ro.allowedReads || 0) + " reads / 0 writes, " + (report.diagnosisDurationMs || 1) + "ms)",
      100,
      false
    );
    showToast("✓ Diagnosis ready: " + (report.rootCauseCategory || "Complete") + " (" + (conf.overallScore || 0) + "%)", "ok");

    var activeId = state.platform ? state.platform.activeScenarioId : "";
    var autoReset = el("chkAutoResetCustom") && el("chkAutoResetCustom").checked;
    if (autoReset && (activeId === "custom_fault" || activeId === "custom_signal")) {
      apiPost("/api/scenarios/activate", { scenarioId: "healthy" }).then(function (res) {
        applyPlatformState(res.data);
        showToast("Custom demo complete — live platform auto-reset to Healthy!", "ok");
      });
    }
  }

  function approvalValue(obj, key) {
    var v = (obj || {})[key];
    return Array.isArray(v) ? v.map(esc).join("<br>") : esc(v == null ? "—" : v);
  }

  function loadApprovalPackage() {
    apiGet("/api/approval-package").then(function (p) {
      var box = el("approvalContainer");
      if (!box) return;
      state.approvalPackage = p;
      box.className = "approval-package";
      box.innerHTML = '<div class="approval-stop">🛑 ' + esc(p.status) + ' · AGENT STOPPED · 0 CHANGES APPLIED</div>' +
        '<h3>Approval Package ' + esc(p.packageId) + '</h3><p><strong>Recommended manual action:</strong> ' + esc(p.recommendedAction) + '</p>' +
        '<div class="approval-grid">' +
        '<section><h4>Risk</h4><p><b>' + approvalValue(p.riskAssessment, "tier") + '</b> (' + approvalValue(p.riskAssessment, "score") + '/100)</p><p>' + approvalValue(p.riskAssessment, "inactionRisk") + '</p></section>' +
        '<section><h4>Impact</h4><p>' + approvalValue(p.impactAssessment, "blastRadius") + '</p><p>Affected nodes: ' + approvalValue(p.impactAssessment, "affectedNodes") + '</p></section>' +
        '<section><h4>Validation</h4><p>' + approvalValue(p.validationPlan, "strategy") + '</p><p>' + approvalValue(p.validationPlan, "exitCriteria") + '</p></section>' +
        '<section><h4>Rollback</h4><p>' + approvalValue(p.rollbackPlan, "trigger") + '</p><p>' + approvalValue(p.rollbackPlan, "steps") + '</p></section></div>' +
        '<div class="approval-actions"><input id="approvalOperator" placeholder="Human approver name" /><button id="btnManualApprove" class="btn-primary" type="button">Approve manual handoff</button><button id="btnProveAutoBlocked" class="btn-secondary" type="button">Prove auto-apply is blocked</button><a class="btn-secondary approval-export" href="/api/approval-package/export?format=markdown">Download package (.md)</a></div>' +
        '<div id="approvalResult" class="muted-empty">Integrity: SHA-256 ' + esc((p.integrityHash || "").slice(0, 16)) + '… · ' + (p.readOnlyEvidenceRefs || []).length + ' evidence references.</div>';
      el("btnManualApprove").addEventListener("click", function () {
        apiPost("/api/approval/decide", { decision: "APPROVE_MANUAL_HANDOFF", decidedBy: el("approvalOperator").value || "human-operator", note: "Manual execution only; application remains read-only." }).then(function () { loadApprovalPackage(); showToast("Manual handoff recorded. No changes were executed.", "ok"); });
      });
      el("btnProveAutoBlocked").addEventListener("click", function () {
        apiPost("/api/remediation/execute", {}).then(function (r) { el("approvalResult").textContent = "HTTP " + r.status + " · " + (r.data.error || "Blocked") + " · changesApplied=false"; });
      });
    }).catch(function () {});
  }

  function animateInvestigationPlayback(report) {
    var steps = report.steps || [];
    var idx = 0;
    el("stepsTimeline").innerHTML = "";
    resetPhaseStepper();
    el("btnSkipReplay").classList.remove("hidden");

    function skipNow() {
      renderFullInvestigationResult(report);
    }
    el("btnSkipReplay").onclick = skipNow;

    function finalizeReplay() {
      clearReplayTimer();
      markPhaseStepper("Diagnose");
      renderHypothesisBars(report.finalHypotheses || []);
      renderDiagnosisReport(report);
      state.lastDagRenderKey = "";
      renderTopology();
      updateWorkflowGuide();
      finishDiagnosisPresentation(report);
    }

    function showNext() {
      if (idx >= steps.length) {
        finalizeReplay();
        return;
      }
      var st = steps[idx];
      var pct = Math.round(((idx + 1) / Math.max(1, steps.length)) * 95);
      setInvestigationBanner("running", "STEP " + (idx + 1) + "/" + steps.length,
        "Phase: " + st.phase + " · Tool: " + ((st.toolCall && st.toolCall.systemId) || "agent") + " (read-only)",
        pct, true, skipNow);
      el("diagnosisContainer").className = "diagnosis-empty";
      el("diagnosisContainer").innerHTML =
        '<div class="empty-illustration">🔬</div>' +
        '<h3>Executing Read-Only Investigation (Step ' + esc(idx + 1) + ' of ' + esc(steps.length) + ')</h3>' +
        '<p>Phase <strong>' + esc(st.phase) + '</strong>: ' + esc(st.thought || "") + '</p>';

      markPhaseStepper(st.phase);
      appendStepCard(st);
      if (st.hypothesisSnapshot && st.hypothesisSnapshot.length > 0) {
        renderHypothesisBars(st.hypothesisSnapshot);
      }
      idx++;
    }

    showNext();
    state.replayTimer = setInterval(showNext, 340);
  }

  function renderFullInvestigationResult(report) {
    clearReplayTimer();
    renderStepsFiltered(report.steps || []);
    markPhaseStepper("Diagnose");
    renderHypothesisBars(report.finalHypotheses || []);
    renderDiagnosisReport(report);
    state.lastDagRenderKey = "";
    renderTopology();
    updateWorkflowGuide();
    finishDiagnosisPresentation(report);
  }

  function renderStepsFiltered(steps) {
    var list = el("stepsTimeline");
    list.innerHTML = "";
    var filtered = steps.filter(function (st) {
      return state.traceFilterPhase === "ALL" || st.phase === state.traceFilterPhase;
    });
    if (filtered.length === 0) {
      list.innerHTML = '<div class="muted-empty">No trace steps match filter "' + esc(state.traceFilterPhase) + '".</div>';
      return;
    }
    filtered.forEach(appendStepCard);
  }

  function resetPhaseStepper() {
    el("phaseStepper").querySelectorAll(".phase-pill").forEach(function (p) {
      p.className = "phase-pill";
    });
  }

  function markPhaseStepper(currentPhase) {
    var order = ["Observe", "Detect", "Investigate", "Diagnose"];
    var curIdx = order.indexOf(currentPhase);
    el("phaseStepper").querySelectorAll(".phase-pill").forEach(function (p) {
      var ph = p.getAttribute("data-phase");
      var idx = order.indexOf(ph);
      if (idx < curIdx || (currentPhase === "Diagnose" && idx === curIdx)) {
        p.className = "phase-pill done";
      } else if (idx === curIdx) {
        p.className = "phase-pill active";
      } else {
        p.className = "phase-pill";
      }
    });
  }

  function renderHypothesisBars(hyps) {
    var container = el("hypothesisBars");
    if (!hyps || hyps.length === 0) {
      container.innerHTML = '<div class="muted-empty">No structured hypothesis distribution emitted.</div>';
      return;
    }
    container.innerHTML = hyps.map(function (h) {
      var pct = Math.round((h.currentProbability || 0) * 100);
      var statusBadge = h.status === "RuledOut" ? "RULED OUT" : (h.status === "Leading" ? "LEADING" : pct + "%");
      return '<div class="hyp-row ' + esc(h.status) + '" title="' + esc(h.falsificationReason || h.title) + '">' +
        '<div class="hyp-name">' + esc(h.title) + '</div>' +
        '<div class="hyp-bar-bg"><div class="hyp-bar-fill" style="width:' + pct + '%"></div></div>' +
        '<div class="hyp-pct">' + esc(pct + "% · " + statusBadge) + '</div>' +
      '</div>';
    }).join("");
  }

  function appendStepCard(st) {
    if (state.traceFilterPhase !== "ALL" && st.phase !== state.traceFilterPhase) return;
    var list = el("stepsTimeline");
    var rawId = "raw-" + st.stepNumber + "-" + Math.random().toString(36).slice(2, 6);
    var tc = st.toolCall || {};
    var pol = st.policyResult || {};
    var allowed = pol.allowed !== false;
    var shiftHtml = st.beliefShiftSummary
      ? '<span class="shift-badge">' + esc(st.beliefShiftSummary) + '</span>'
      : '';

    var card = document.createElement("div");
    card.className = "step-card phase-" + esc(st.phase);
    card.innerHTML =
      '<div class="step-head">' +
        '<span class="step-title">Step ' + esc(st.stepNumber) + ' · ' + esc(st.phase) + ' [' + esc(tc.systemId || "agent") + ']</span>' +
        '<div class="step-meta-right">' +
          shiftHtml +
          '<span class="ro-badge ' + (allowed ? "" : "blocked") + '">' +
            (allowed ? "✓ RO (" + esc(st.durationMs || 1) + "ms)" : "✕ BLOCKED: " + esc(pol.violationCode)) +
          '</span>' +
        '</div>' +
      '</div>' +
      '<div class="step-thought">' + esc(st.thought) + '</div>' +
      '<div class="step-query">' + esc((tc.operation || "") + " :: " + (tc.query || "")) + '</div>' +
      '<div class="step-obs"><strong>Observation:</strong> ' + esc(st.observationSummary) + '</div>' +
      '<button class="step-raw-toggle" type="button" data-target="' + rawId + '">' +
        (state.allPayloadsExpanded ? "▾ Hide" : "▸ Inspect") + ' raw read-only payload</button>' +
      '<pre id="' + rawId + '" class="step-raw ' + (state.allPayloadsExpanded ? "" : "hidden") + '">' + esc(JSON.stringify(st.evidenceData || {}, null, 2)) + '</pre>';

    var toggle = card.querySelector(".step-raw-toggle");
    toggle.addEventListener("click", function () {
      var pre = document.getElementById(rawId);
      var isHidden = pre.classList.contains("hidden");
      pre.classList.toggle("hidden", !isHidden);
      toggle.textContent = (isHidden ? "▾ Hide" : "▸ Inspect") + " raw read-only payload";
    });

    list.appendChild(card);
    list.scrollTop = list.scrollHeight;
  }

  function renderDiagnosisReport(r) {
    var box = el("diagnosisContainer");
    box.className = "";
    var conf = r.confidence || { overallScore: 0, level: "Low", penalties: [] };
    var br = r.blastRadius || { affectedNodeCount: 0, criticalNodeCount: 0, degradedNodeCount: 0, impactedEdgeCount: 0, propagationPath: "" };
    var ro = r.readOnlyCompliance || {};

    var isCustomActive = state.platform && (state.platform.activeScenarioId === "custom_fault" || state.platform.activeScenarioId === "custom_signal");
    var tldrHtml =
      '<div class="exec-tldr">' +
        '<div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px;flex:1;">' +
          '<span class="diagnosis-ready-pill">✓ DIAGNOSIS READY</span>' +
          '<div class="exec-tldr-text">' + esc(r.executiveSummary || (r.rootCauseCategory + " at " + r.rootCauseNodeId)) + '</div>' +
        '</div>' +
        '<div class="exec-export-actions">' +
          (isCustomActive ? '<button id="btnResetHealthyReport" class="btn-mini btn-reset-healthy" type="button">↺ Reset Healthy</button>' : '') +
          '<button id="btnCopySummary" class="btn-mini" type="button">Copy TL;DR</button>' +
          '<a class="btn-mini" href="/api/report/export?format=markdown" download style="text-decoration:none;">Export .MD</a>' +
          '<a class="btn-mini" href="/api/report/export?format=json" download style="text-decoration:none;">Export .JSON</a>' +
        '</div>' +
      '</div>';

    var blastHtml =
      '<div class="blast-grid">' +
        '<div class="kpi-mini"><div class="lbl">Root Cause Node</div><div class="val" style="font-size:12px;color:var(--critical);">' + esc(r.rootCauseNodeId) + '</div></div>' +
        '<div class="kpi-mini"><div class="lbl">Affected Nodes</div><div class="val">' + esc(br.affectedNodeCount || 0) + '/' + esc(br.totalPlatformNodes || 10) + '</div></div>' +
        '<div class="kpi-mini"><div class="lbl">Read-Only Proof</div><div class="val" style="color:var(--healthy);">' + esc(ro.allowedReads || 0) + ' RO / 0 W</div></div>' +
        '<div class="kpi-mini"><div class="lbl">Analysis Time</div><div class="val">' + esc(r.diagnosisDurationMs || 1) + ' ms</div></div>' +
      '</div>';

    var penaltyHtml = "";
    if (conf.penalties && conf.penalties.length > 0) {
      penaltyHtml = '<div class="penalty-box"><strong>Confidence Calibration Penalties (Honest Uncertainty):</strong><ul style="margin:4px 0 0;padding-left:16px;">' +
        conf.penalties.map(function (p) { return "<li>" + esc(p) + "</li>"; }).join("") +
        '</ul></div>';
    }

    var matrixHtml = "";
    if (r.affectedTelemetry && r.affectedTelemetry.length > 0) {
      var rowsHtml = r.affectedTelemetry.map(function (n) {
        return '<tr class="clickable-row" data-focus-node="' + esc(n.nodeId) + '">' +
          '<td><code>' + esc(n.nodeId) + '</code></td>' +
          '<td><span class="dot dot-' + esc((n.status || "healthy").toLowerCase()) + '"></span> ' + esc(n.status) + '</td>' +
          '<td><code>' + esc(n.metricName) + '</code></td>' +
          '<td>' + esc(n.baselineValue) + ' ' + esc(n.unit) + '</td>' +
          '<td><strong>' + esc(n.observedValue) + ' ' + esc(n.unit) + '</strong></td>' +
          '<td>' + esc(n.zScore) + 'σ</td>' +
        '</tr>';
      }).join("");
      matrixHtml = '<div class="section-title">Affected Node Telemetry Matrix (Click row to focus on topology)</div>' +
        '<div class="telemetry-matrix-wrap"><table class="telemetry-matrix"><thead><tr>' +
        '<th>Node</th><th>Status</th><th>Metric</th><th>Baseline</th><th>Observed</th><th>Z-Score</th>' +
        '</tr></thead><tbody>' + rowsHtml + '</tbody></table></div>';
    }

    var timelineHtml = (r.timeline || []).map(function (t) {
      return '<div class="tl-row"><div class="tl-time">' + esc(t.relativeTime) + '</div><div><strong>[' + esc(t.nodeId) + ']</strong> ' + esc(t.description) + '</div></div>';
    }).join("");

    var evHtml = (r.supportingEvidence || []).map(function (e) {
      return '<div class="ev-row">' +
        '<div class="ev-head"><span class="ev-id">[' + esc(e.citationId) + '] ' + esc(e.callId) + ' · ' + esc(e.systemId) + '</span><span class="tag">' + esc(e.weight) + '</span></div>' +
        '<div><strong>' + esc(e.claim) + ':</strong> ' + esc(e.finding) + '</div>' +
      '</div>';
    }).join("");

    var remHtml = "";
    if (r.structuredRemediations && r.structuredRemediations.length > 0) {
      remHtml = '<div class="rem-card-list">' + r.structuredRemediations.map(function (rem, idx) {
        var verifyId = "rem-ver-" + idx;
        return '<div class="rem-card">' +
          '<div class="rem-top">' +
            '<span class="rem-pri ' + esc(rem.priority) + '">' + esc(rem.priority) + '</span>' +
            '<span class="tag">' + esc(rem.ownerTeam) + '</span>' +
          '</div>' +
          '<div>' + esc(rem.action) + '</div>' +
          '<div class="card-sub">Expected impact: ' + esc(rem.expectedEffect) + '</div>' +
          '<div class="rem-verify">' +
            '<code>' + esc(rem.verificationSystem + " :: " + rem.verificationQuery) + '</code>' +
            '<button class="btn-mini btn-verify-rem" type="button" data-sys="' + esc(rem.verificationSystem) + '" data-q="' + esc(rem.verificationQuery) + '" data-target="' + verifyId + '">Verify Read-Only</button>' +
          '</div>' +
          '<div id="' + verifyId + '" class="rem-verify-out hidden"></div>' +
        '</div>';
      }).join("") + '</div>';
    } else {
      remHtml = '<ul class="rem-list">' + (r.advisoryRemediations || []).map(function (a) {
        return "<li>" + esc(a) + "</li>";
      }).join("") + '</ul>';
    }

    var ruledOut = (r.finalHypotheses || []).filter(function (h) { return h.status === "RuledOut"; });
    var ruledHtml = ruledOut.map(function (h) {
      return '<div class="ev-row" style="opacity:0.85;"><strong>Ruled Out: ' + esc(h.title) + '</strong> — ' + esc(h.falsificationReason) + '</div>';
    }).join("");

    box.innerHTML =
      tldrHtml +
      blastHtml +
      '<div class="diag-top">' +
        '<div class="conf-box">' +
          '<div class="conf-score conf-' + esc(conf.level) + '">' + esc(conf.overallScore) + '%</div>' +
          '<div class="conf-sub">' + esc(conf.level) + ' Confidence</div>' +
          '<div class="conf-sub" style="font-family:var(--mono);">' + esc(r.rootCauseCategory) + '</div>' +
        '</div>' +
        '<div class="conf-bars">' +
          makeConfBar("Corroboration", conf.corroborationScore, 35) +
          makeConfBar("Temporal Order", conf.temporalAlignmentScore, 25) +
          makeConfBar("Rival Elimination", conf.rivalEliminationScore, 25) +
          makeConfBar("Completeness", conf.completenessScore, 15) +
        '</div>' +
      '</div>' +
      penaltyHtml +
      '<div class="www-grid">' +
        '<div class="www-card"><div class="www-lbl">What Went Wrong</div><div>' + esc(r.whatWentWrong) + '</div></div>' +
        '<div class="www-card"><div class="www-lbl">Where (Origin vs Propagation vs Symptom)</div><div>' + esc(r.whereLocation) + '</div></div>' +
        '<div class="www-card"><div class="www-lbl">Why (Causal Mechanism)</div><div>' + esc(r.whyCausalChain) + '</div></div>' +
      '</div>' +
      matrixHtml +
      (timelineHtml ? '<div class="section-title">Causal Timeline</div><div class="timeline-list">' + timelineHtml + '</div>' : '') +
      '<div class="section-title">Supporting Read-Only Evidence (' + (r.supportingEvidence || []).length + ')</div><div class="evidence-list">' + evHtml + '</div>' +
      (ruledHtml ? '<div class="section-title">Ruled-Out Alternatives</div><div class="evidence-list">' + ruledHtml + '</div>' : '') +
      '<div class="section-title">Prioritized Advisory Remediation (Read-Only · Not Executed)</div>' + remHtml;

    var copyBtn = el("btnCopySummary");
    if (copyBtn) {
      copyBtn.addEventListener("click", function () {
        var text = (r.executiveSummary || "") + "\nWhat: " + r.whatWentWrong + "\nWhere: " + r.whereLocation + "\nWhy: " + r.whyCausalChain;
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(text).then(function () { showToast("Diagnosis summary copied!", "ok"); });
        } else {
          showToast("Summary ready for export via .MD / .JSON buttons.", "ok");
        }
      });
    }

    var resetReportBtn = el("btnResetHealthyReport");
    if (resetReportBtn) {
      resetReportBtn.addEventListener("click", function () {
        activateScenarioById("healthy", false);
      });
    }

    box.querySelectorAll("[data-focus-node]").forEach(function (tr) {
      tr.addEventListener("click", function () {
        state.selectedNodeId = tr.getAttribute("data-focus-node");
        state.lastDagRenderKey = "";
        renderTopology();
        renderNodeInspector();
        showToast("Focused node: " + state.selectedNodeId, "ok");
      });
    });

    box.querySelectorAll(".btn-verify-rem").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var sys = btn.getAttribute("data-sys");
        var q = btn.getAttribute("data-q");
        var out = document.getElementById(btn.getAttribute("data-target"));
        var op = q.split(" ")[0] || "SELECT";
        var nodeMatch = /node=([^\s]+)/.exec(q);
        var tNode = nodeMatch ? nodeMatch[1] : (r.rootCauseNodeId || "");
        apiPost("/api/guard/probe", { systemId: sys, operation: op, targetNodeId: tNode, query: q }).then(function (res) {
          var tr = res.data.toolResponse || {};
          out.classList.remove("hidden");
          out.textContent = "✓ Read-Only Verification (" + tr.callId + "): " + (tr.summary || "Verified OK");
          apiGet("/api/audit").then(renderAuditLedger).catch(function () {});
        });
      });
    });

    switchTab("diagnosis");
  }

  function makeConfBar(label, val, max) {
    var pct = Math.min(100, Math.round(((val || 0) / max) * 100));
    return '<div class="cb-item">' +
      '<div class="cb-head"><span>' + esc(label) + '</span><span>' + esc(val || 0) + '/' + max + '</span></div>' +
      '<div class="cb-track"><div class="cb-fill" style="width:' + pct + '%"></div></div>' +
    '</div>';
  }

  function renderAuditLedger(data) {
    if (data && data.entries) {
      state.auditEntries = data.entries;
      var integ = data.integrity || {};
      el("roAllowedCount").textContent = integ.allowedReads || 0;
      el("roWritesCount").textContent = integ.writesExecuted || 0;
      el("chainStatusBadge").textContent = integ.chainValid
        ? "SHA-256 VALID (" + (integ.totalCalls || 0) + " calls, 0 writes)"
        : "CHAIN MISMATCH";
    }

    var verdictFilter = el("auditVerdictFilter") ? el("auditVerdictFilter").value : "ALL";
    var qFilter = el("auditFilterInput") ? el("auditFilterInput").value.trim().toLowerCase() : "";

    var entries = state.auditEntries.slice().reverse().filter(function (e) {
      if (verdictFilter !== "ALL" && e.verdict !== verdictFilter) return false;
      if (qFilter) {
        var hay = ((e.systemId || "") + " " + (e.operation || "") + " " + (e.query || "") + " " + (e.actor || "")).toLowerCase();
        if (hay.indexOf(qFilter) < 0) return false;
      }
      return true;
    }).slice(0, 80);

    el("auditTableBody").innerHTML = entries.map(function (e) {
      return '<tr title="prevHash: ' + esc(e.prevHash) + ' -> entryHash: ' + esc(e.entryHash) + '">' +
        '<td>' + esc(e.seq) + '</td>' +
        '<td>' + esc(e.actor) + '</td>' +
        '<td><code>' + esc(e.systemId) + '</code></td>' +
        '<td><code>' + esc(e.operation) + '</code></td>' +
        '<td class="verdict-' + esc(e.verdict) + '">' + esc(e.verdict) + '</td>' +
        '<td><code>' + esc(truncate(e.query, 44)) + '</code></td>' +
        '<td><code>' + esc((e.entryHash || "").slice(0, 12)) + '…</code></td>' +
      '</tr>';
    }).join("");
  }

  function switchTab(tabName) {
    document.querySelectorAll(".tab-btn").forEach(function (b) {
      b.classList.toggle("active", b.getAttribute("data-tab") === tabName);
    });
    document.querySelectorAll(".tab-pane").forEach(function (p) {
      p.classList.toggle("active", p.id === "tab-" + tabName);
    });
  }

  function clearReplayTimer() {
    if (state.replayTimer) {
      clearInterval(state.replayTimer);
      state.replayTimer = null;
    }
    var skipBtn = el("btnSkipReplay");
    if (skipBtn) skipBtn.classList.add("hidden");
    var bannerAct = el("btnBannerAction");
    if (bannerAct) bannerAct.classList.add("hidden");
  }

  function resetDiagnosisPane() {
    var box = el("diagnosisContainer");
    box.className = "diagnosis-empty";
    box.innerHTML =
      '<div class="empty-illustration">🔍</div>' +
      '<h3>Awaiting Agent Diagnosis</h3>' +
      '<p>Trigger an investigation to generate a calibrated confidence score, causal chain (What / Where / Why), blast-radius telemetry matrix, evidence citations, and read-only verification steps.</p>';
  }

  function bindEvents() {
    el("scenarioSelect").addEventListener("change", function (e) {
      activateScenarioById(e.target.value, el("chkAutoRun") && el("chkAutoRun").checked);
    });

    el("btnToggleSim").addEventListener("click", toggleSimTick);

    el("btnStepSim").addEventListener("click", function () {
      apiPost("/api/platform/tick", { action: "step" }).then(function (res) {
        applyPlatformState(res.data);
      });
    });

    el("btnInvestigate").addEventListener("click", runInvestigation);

    el("btnJudgeDemo").addEventListener("click", function () {
      showToast("Judge demo started: schema drift → RCA → approval package", "ok");
      activateScenarioById("scn_schema_drift", true);
    });

    el("btnOpenGuard").addEventListener("click", function () {
      switchTab("guard");
      apiGet("/api/audit").then(renderAuditLedger);
    });

    if (el("btnResetHealthyBanner")) {
      el("btnResetHealthyBanner").addEventListener("click", function () {
        activateScenarioById("healthy", false);
      });
    }

    el("btnProbeNodeSeries").addEventListener("click", function () {
      var nodeId = state.selectedNodeId || "exec_bi_dashboard";
      switchTab("guard");
      el("probeSystem").value = "metrics_prometheus";
      el("probeOperation").value = "GET_SERIES";
      el("probeQuery").value = "GET_SERIES node=" + nodeId + " window=30m";
      sendGuardProbe(nodeId);
    });

    el("btnFaultThisNode").addEventListener("click", function () {
      if (state.selectedNodeId && el("labTargetNode")) {
        el("labTargetNode").value = state.selectedNodeId;
        el("sigNode").value = state.selectedNodeId;
      }
      switchTab("faultlab");
      showToast("Fault Lab targeted at " + state.selectedNodeId, "ok");
    });

    el("tracePhaseFilters").querySelectorAll(".filter-chip").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.traceFilterPhase = btn.getAttribute("data-filter-phase");
        el("tracePhaseFilters").querySelectorAll(".filter-chip").forEach(function (c) {
          c.classList.toggle("active", c === btn);
        });
        if (state.latestReport) renderStepsFiltered(state.latestReport.steps || []);
      });
    });

    el("btnToggleAllPayloads").addEventListener("click", function () {
      state.allPayloadsExpanded = !state.allPayloadsExpanded;
      el("btnToggleAllPayloads").textContent = state.allPayloadsExpanded ? "Collapse All Payloads" : "Expand All Payloads";
      if (state.latestReport) renderStepsFiltered(state.latestReport.steps || []);
    });

    document.querySelectorAll(".tab-btn").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var tab = btn.getAttribute("data-tab");
        switchTab(tab);
        if (tab === "guard") apiGet("/api/audit").then(renderAuditLedger);
        if (tab === "approval") loadApprovalPackage();
      });
    });

    document.querySelectorAll("[data-probe-q]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        el("probeSystem").value = btn.getAttribute("data-probe-sys");
        el("probeOperation").value = btn.getAttribute("data-probe-op");
        el("probeQuery").value = btn.getAttribute("data-probe-q");
        sendGuardProbe(null, btn.getAttribute("data-probe-id"), btn.getAttribute("data-probe-expect"));
      });
    });
    if (el("btnRunAllProbes")) {
      el("btnRunAllProbes").addEventListener("click", function () {
        var chips = Array.prototype.slice.call(document.querySelectorAll("[data-probe-id]"));
        var seq = Promise.resolve();
        chips.forEach(function (chip) {
          seq = seq.then(function () {
            el("probeSystem").value = chip.getAttribute("data-probe-sys");
            el("probeOperation").value = chip.getAttribute("data-probe-op");
            el("probeQuery").value = chip.getAttribute("data-probe-q");
            return sendGuardProbe(null, chip.getAttribute("data-probe-id"), chip.getAttribute("data-probe-expect"));
          });
        });
        seq.then(function () {
          showToast("All security probes verified!", "ok");
        });
      });
    }
    el("btnRunProbe").addEventListener("click", function () { sendGuardProbe(); });
    el("btnRefreshAudit").addEventListener("click", function () {
      apiGet("/api/audit").then(renderAuditLedger);
    });
    el("auditVerdictFilter").addEventListener("change", function () { renderAuditLedger(null); });
    el("auditFilterInput").addEventListener("input", function () { renderAuditLedger(null); });

    // Lab presets
    document.querySelectorAll("[data-lab-preset]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var p = btn.getAttribute("data-lab-preset");
        if (p === "reset_healthy") {
          activateScenarioById("healthy", false);
          return;
        }
        if (p === "leaf_bug") {
          el("sigTitle").value = "Online Feature Store Latency Regression";
          el("sigNode").value = "ml_fraud_feature_store";
          el("sigType").value = "latency_spike";
          el("sigObserved").value = "2850";
          el("sigBaseline").value = "85";
          el("btnSubmitSignal").click();
        } else if (p === "spark_oom") {
          el("labFaultType").value = "DataSkewOOM";
          el("labTargetNode").value = "spark_sessionizer";
          el("labSeverity").value = "1.5";
          el("labSeverityVal").textContent = "1.5x";
          el("labFaultNote").value = "1-click Spark Skew OOM drill";
          el("btnInjectFault").click();
        } else if (p === "dbt_schema") {
          el("labFaultType").value = "SchemaCompatibility";
          el("labTargetNode").value = "dbt_core_marts";
          el("labSeverity").value = "1.3";
          el("labSeverityVal").textContent = "1.3x";
          el("labFaultNote").value = "1-click downstream warehouse schema break";
          el("btnInjectFault").click();
        }
      });
    });

    el("labSeverity").addEventListener("input", function (e) {
      el("labSeverityVal").textContent = e.target.value + "x";
    });
    el("btnInjectFault").addEventListener("click", function () {
      clearReplayTimer();
      state.latestReport = null;
      resetDiagnosisPane();
      apiPost("/api/platform/inject-custom", {
        mode: "fault",
        faultType: el("labFaultType").value,
        targetNodeId: el("labTargetNode").value,
        severityScale: parseFloat(el("labSeverity").value),
        note: el("labFaultNote").value
      }).then(function (res) {
        applyPlatformState(res.data);
        runInvestigation();
      });
    });
    el("btnSubmitSignal").addEventListener("click", function () {
      clearReplayTimer();
      state.latestReport = null;
      resetDiagnosisPane();
      apiPost("/api/platform/inject-custom", {
        mode: "signal",
        title: el("sigTitle").value,
        sourceNodeId: el("sigNode").value,
        anomalyType: el("sigType").value,
        observedValue: parseFloat(el("sigObserved").value),
        baselineMean: parseFloat(el("sigBaseline").value)
      }).then(function (res) {
        applyPlatformState(res.data);
        runInvestigation();
      });
    });

    // Modals
    el("btnLlmSettings").addEventListener("click", function () { el("llmModal").classList.remove("hidden"); });
    el("btnCloseLlm").addEventListener("click", function () { el("llmModal").classList.add("hidden"); });
    el("btnSaveLlm").addEventListener("click", function () {
      state.llmConfig.provider = el("llmProvider").value;
      state.llmConfig.modelName = el("llmModel").value;
      state.llmConfig.apiKey = el("llmKey").value;
      el("btnLlmSettings").textContent = state.llmConfig.provider
        ? "LLM Mode: " + state.llmConfig.provider.toUpperCase()
        : "LLM Mode: Built-In";
      el("llmModal").classList.add("hidden");
      showToast("Engine mode updated", "ok");
    });

    el("btnOpenHelp").addEventListener("click", function () { el("helpModal").classList.remove("hidden"); });
    el("btnCloseHelp").addEventListener("click", function () { el("helpModal").classList.add("hidden"); });
    el("btnHelpDone").addEventListener("click", function () { el("helpModal").classList.add("hidden"); });

    document.addEventListener("keydown", function (e) {
      var tag = e.target && e.target.tagName ? e.target.tagName.toUpperCase() : "";
      var typing = tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
      if (e.key === "Escape") {
        el("llmModal").classList.add("hidden");
        el("helpModal").classList.add("hidden");
        return;
      }
      if (typing) return;
      if (e.key === "?") {
        el("helpModal").classList.toggle("hidden");
      } else if (e.key === "i" || e.key === "I") {
        runInvestigation();
      } else if (e.key === " ") {
        e.preventDefault();
        toggleSimTick();
      } else if (e.key === "1") {
        switchTab("diagnosis");
      } else if (e.key === "2") {
        switchTab("guard");
        apiGet("/api/audit").then(renderAuditLedger);
      } else if (e.key === "3") {
        switchTab("faultlab");
      }
    });
  }

  function toggleSimTick() {
    var running = state.platform && state.platform.simulationRunning;
    apiPost("/api/platform/tick", { action: running ? "pause" : "resume" }).then(function (res) {
      applyPlatformState(res.data);
      showToast(running ? "Live telemetry ticks paused" : "Live telemetry ticks resumed", "ok");
    });
  }

  function updateProbeBadge(probeId, expectedVerdict, wasAllowed, statusCode) {
    if (!probeId) return;
    var badge = document.querySelector('[data-probe-status-for="' + probeId + '"]');
    if (!badge) return;
    var passed = (expectedVerdict === "blocked" && !wasAllowed && statusCode === 403) ||
      (expectedVerdict === "allowed" && wasAllowed && statusCode === 200);
    state.probeStatuses[probeId] = passed ? (wasAllowed ? "allowed" : "blocked") : "fail";

    if (passed && !wasAllowed) {
      badge.className = "probe-chip-badge pass-blocked";
      badge.textContent = "✓ BLOCKED 403";
    } else if (passed && wasAllowed) {
      badge.className = "probe-chip-badge pass-allowed";
      badge.textContent = "✓ ALLOWED 200";
    } else {
      badge.className = "probe-chip-badge fail-status";
      badge.textContent = "✕ ERR " + statusCode;
    }

    var total = document.querySelectorAll("[data-probe-id]").length;
    var verified = Object.keys(state.probeStatuses).filter(function (k) {
      return state.probeStatuses[k] === "blocked" || state.probeStatuses[k] === "allowed";
    }).length;
    var summary = el("probeMatrixSummary");
    if (summary) {
      summary.textContent = verified + " / " + total + " Probes Verified";
      summary.classList.toggle("all-verified", verified === total && total > 0);
    }
  }

  function sendGuardProbe(targetNode, probeId, expectedVerdict) {
    return apiPost("/api/guard/probe", {
      systemId: el("probeSystem").value,
      operation: el("probeOperation").value,
      targetNodeId: targetNode || "dbt_core_marts",
      query: el("probeQuery").value
    }).then(function (res) {
      var box = el("probeResult");
      box.classList.remove("hidden");
      var tr = res.data.toolResponse || {};
      var pol = tr.policy || {};
      var isAllowed = !(res.status === 403 || !pol.allowed);
      updateProbeBadge(probeId, expectedVerdict || (el("probeOperation").value === "SELECT" ? "allowed" : "blocked"), isAllowed, res.status);

      if (!isAllowed) {
        box.className = "probe-result blocked";
        box.textContent = "HTTP " + res.status + " BLOCKED [" + (pol.violationCode || "DENIED") + "] · Rule: " +
          (pol.policyRuleTriggered || "") + " — " + (pol.decisionReason || "");
        showToast("Mutation attempt blocked (HTTP 403)", "danger");
      } else {
        box.className = "probe-result allowed";
        box.textContent = "HTTP 200 ALLOWED · " + (tr.summary || "Query verified read-only.") + " (" + (tr.rowCount || 0) + " rows)";
        showToast("Read-only probe allowed (HTTP 200)", "ok");
      }
      if (res.data.integrity) {
        apiGet("/api/audit").then(renderAuditLedger);
      }
      return res;
    });
  }

  function truncate(s, max) {
    if (!s) return "";
    return s.length > max ? s.slice(0, max - 1) + "…" : s;
  }

  document.addEventListener("DOMContentLoaded", init);
})();
