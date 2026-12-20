(function () {
  "use strict";

  var API = "/api/pa";
  var state = { on: false, settings: {}, lastScan: 0 };
  var pollTimer = null;
  var flashTimer = null;

  function $(id) { return document.getElementById(id); }
  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function num(v, d) {
    var n = Number(v);
    return isFinite(n) ? n : (d || 0);
  }
  function money(v) {
    var n = num(v, 0);
    var s = Math.abs(n) >= 1000
      ? n.toLocaleString("en-IN", { maximumFractionDigits: 0 })
      : n.toLocaleString("en-IN", { maximumFractionDigits: 2 });
    return "\u20b9" + s;
  }
  function pnlClass(v) { return num(v, 0) > 0 ? "pos" : (num(v, 0) < 0 ? "neg" : "mut"); }
  function dirLabel(d) {
    if (d > 0) return '<span class="long">LONG</span>';
    if (d < 0) return '<span class="short">SHORT</span>';
    return '<span class="mut">-</span>';
  }
  function pad2(n) { return (n < 10 ? "0" : "") + n; }
  function camel(k) { return String(k).replace(/_([a-z])/g, function (_, c) { return c.toUpperCase(); }); }
  function htfLabel(d) {
    if (d > 0) return '<span class="long">BULL</span>';
    if (d < 0) return '<span class="short">BEAR</span>';
    return '<span class="mut">flat</span>';
  }

  function visible() {
    var fe = window.frameElement;
    if (!fe) return true;
    return !!(fe.offsetParent && fe.clientHeight > 0);
  }

  // ----- small UI helpers ----------------------------------------------------
  function flash(msg, cls) {
    var el = $("paFlash");
    if (!el) return;
    el.textContent = msg;
    el.className = cls || "mut";
    if (flashTimer) clearTimeout(flashTimer);
    flashTimer = setTimeout(function () { el.textContent = ""; }, 6000);
  }
  function markBoot(ok, msg) {
    var el = $("paBoot");
    if (!el) return;
    el.textContent = msg || (ok ? "UI ready" : "UI failed");
    el.style.color = ok ? "#7dffb0" : "#ff8a8a";
  }

  // ----- IST clock / market window ------------------------------------------
  function istParts() {
    var d = new Date(Date.now() + 330 * 60000);
    return { min: d.getUTCHours() * 60 + d.getUTCMinutes(), dow: d.getUTCDay() };
  }
  function hhmmMin(s) {
    var m = /^(\d{1,2}):(\d{2})$/.exec(String(s == null ? "" : s));
    if (!m) return null;
    return parseInt(m[1], 10) * 60 + parseInt(m[2], 10);
  }
  function marketOpen(settings) {
    var start = hhmmMin(settings && settings.session_start);
    var end = hhmmMin(settings && settings.session_end);
    if (start == null || end == null) return false;
    var p = istParts();
    var weekend = p.dow === 0 || p.dow === 6;
    return !weekend && p.min >= start && p.min <= end;
  }
  function renderMarket(settings) {
    var el = $("paMarket");
    if (!el) return;
    var p = istParts();
    var open = marketOpen(settings);
    el.textContent = "market: " + (open ? "OPEN" : "CLOSED") +
      " (IST " + pad2(Math.floor(p.min / 60)) + ":" + pad2(p.min % 60) + ")";
    el.style.color = open ? "#7dffb0" : "#ffce7a";
  }

  function api(path, body) {
    var opt = { headers: { "Content-Type": "application/json" } };
    if (body !== undefined) {
      opt.method = "POST";
      opt.body = JSON.stringify(body);
    }
    return fetch(API + path, opt).then(function (r) { return r.json(); });
  }

  // ----- settings schema -----------------------------------------------------
  var FIELDS = [
    { key: "timeframe", label: "Timeframe", type: "select", opts: ["1min", "3min", "5min", "15min", "25min", "60min"] },
    { key: "use_forming", label: "Check Forming Candle (fast, repaint risk)", type: "checkbox" },
    { key: "min_confidence", label: "Min Confidence (0-100)", type: "number", step: "1" },
    { key: "rr", label: "Target R:R", type: "number", step: "0.1" },
    { key: "option_sl_pct", label: "Option SL (% premium)", type: "number", step: "0.5" },
    { key: "lots", label: "Lots (fallback if risk=0)", type: "number", step: "0.01" },
    { key: "max_open", label: "Max Open Positions", type: "number", step: "1" },
    { key: "max_trades_day", label: "Max Trades / Day", type: "number", step: "1" },
    { key: "daily_loss_pct", label: "Daily Loss Cap (%)", type: "number", step: "0.5" },
    { key: "pool", label: "Paper Pool (\u20b9)", type: "number", step: "1000" },
    { key: "scan_secs", label: "Scan Idle Cadence (sec)", type: "number", step: "1" },
    { key: "session_start", label: "Session Start (IST)", type: "text" },
    { key: "session_end", label: "Session End (IST)", type: "text" },
    { key: "indices", label: "Trade Indices", type: "checkbox" },
    { key: "commodities", label: "Trade Commodities", type: "checkbox" },
    { key: "trail", label: "Trail After First Leg", type: "checkbox" },
    { key: "htf", label: "Higher Timeframe", type: "select", opts: ["5min", "15min", "25min", "60min"] },
    { key: "htf_required", label: "Hard HTF Alignment", type: "checkbox" },
    { key: "risk_per_trade_pct", label: "Risk / Trade (% pool, 0=off)", type: "number", step: "0.1" },
    { key: "max_open_per_group", label: "Max Open / Group", type: "number", step: "1" },
    { key: "max_per_underlying", label: "Max Open / Underlying", type: "number", step: "1" },
    { key: "eod_exit", label: "Square-off at Session End", type: "checkbox" },
    { key: "max_hold_min", label: "Max Hold (min)", type: "number", step: "1" },
    { key: "iv_max_pct", label: "Max ATM IV (%)", type: "number", step: "1" },
    { key: "expiry_guard", label: "Expiry-day Guard", type: "checkbox" },
    { key: "slippage_ticks", label: "Slippage (ticks/side)", type: "number", step: "0.5" },
    { key: "costs_on", label: "Charge Costs in P&L", type: "checkbox" }
  ];

  function buildSettings(settings) {
    var root = $("paSettings");
    if (!root) return;
    var buildEl = $("paBuild");
    root.innerHTML = FIELDS.map(function (f) {
      var v = settings[f.key];
      if (v === undefined) v = settings[camel(f.key)];
      var id = "paSet_" + f.key;
      if (f.type === "checkbox") {
        return '<label class="pa-field" style="flex-direction:row;align-items:center;gap:8px;">' +
          '<input type="checkbox" id="' + id + '"' + (v ? " checked" : "") + '>' +
          '<span>' + esc(f.label) + '</span></label>';
      }
      if (f.type === "select") {
        var opts = (f.opts || []).map(function (o) {
          return '<option value="' + esc(o) + '"' + (String(o) === String(v) ? " selected" : "") + '>' + esc(o) + '</option>';
        }).join("");
        return '<label class="pa-field"><span>' + esc(f.label) + '</span><select id="' + id + '">' + opts + '</select></label>';
      }
      return '<label class="pa-field"><span>' + esc(f.label) + '</span>' +
        '<input type="' + f.type + '" step="' + (f.step || "any") + '" id="' + id + '" value="' + esc(v) + '"></label>';
    }).join("");
    if (buildEl) buildEl.textContent = "UI build v6 - " + FIELDS.length + " fields";
  }

  function collectSettings() {
    var out = {};
    FIELDS.forEach(function (f) {
      var el = $("paSet_" + f.key);
      if (!el) return;
      if (f.type === "checkbox") out[f.key] = !!el.checked;
      else if (f.type === "number") out[f.key] = num(el.value, 0);
      else out[f.key] = el.value;
    });
    return out;
  }

  // ----- renderers -----------------------------------------------------------
  function renderStats(st) {
    st = st || {};
    var cards = [
      { k: "Closed Trades", v: num(st.trades, 0) },
      { k: "Win Rate", v: num(st.winRate, 0) + "%" },
      { k: "Net P&L", v: money(st.netPnl), cls: pnlClass(st.netPnl) },
      { k: "Open P&L", v: money(st.openPnl), cls: pnlClass(st.openPnl) },
      { k: "Day P&L", v: money(st.dayPnl), cls: pnlClass(st.dayPnl) },
      { k: "Trades Today", v: num(st.tradesToday, 0) }
    ];
    $("paStats").innerHTML = cards.map(function (c) {
      return '<div class="pa-stat"><div class="k">' + esc(c.k) + '</div><div class="v ' + (c.cls || "") + '">' + esc(c.v) + '</div></div>';
    }).join("");
  }

  function renderSignals(list) {
    var tb = $("paSignals").querySelector("tbody");
    list = list || [];
    if (!list.length) { tb.innerHTML = ""; $("paSignalsEmpty").style.display = ""; return; }
    $("paSignalsEmpty").style.display = "none";
    tb.innerHTML = list.map(function (s) {
      return "<tr>" +
        "<td>" + esc(s.name) + "</td>" +
        "<td>" + esc(s.kind) + "</td>" +
        "<td>" + dirLabel(num(s.dir, 0)) + "</td>" +
        "<td>" + esc(num(s.score, 0)) + "</td>" +
        "<td>" + htfLabel(num(s.htf, 0)) + "</td>" +
        "<td>" + (num(s.vwap, 0) > 0 ? esc(num(s.vwap, 0)) : "<span class='mut'>-</span>") + "</td>" +
        "<td>" + esc(s.scenario) + "</td>" +
        "<td>" + esc(num(s.entry, 0)) + "</td>" +
        "<td>" + esc(num(s.stop, 0)) + "</td>" +
        "<td>" + esc(num(s.target, 0)) + "</td>" +
        "<td>" + esc(num(s.atr, 0)) + "</td>" +
        "<td class='mut'>" + esc(num(s.bars, 0)) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderPositions(list) {
    var tb = $("paPositions").querySelector("tbody");
    list = list || [];
    if (!list.length) { tb.innerHTML = ""; $("paPositionsEmpty").style.display = ""; return; }
    $("paPositionsEmpty").style.display = "none";
    tb.innerHTML = list.map(function (p) {
      return "<tr>" +
        "<td>" + esc(p.underlying) + "</td>" +
        "<td>" + esc(p.symbol) + " <span class='pa-tag'>" + esc(p.tradable) + (p.option_type ? " " + esc(p.option_type) : "") + "</span></td>" +
        "<td>" + dirLabel(num(p.bias != null ? p.bias : p.dir, 0)) + "</td>" +
        "<td>" + esc(num(p.qty, 0)) + "</td>" +
        "<td>" + esc(num(p.entry, 0)) + "</td>" +
        "<td>" + esc(num(p.ltp, 0)) + "</td>" +
        "<td>" + esc(num(p.sl, 0)) + "</td>" +
        "<td>" + esc(num(p.tp, 0)) + "</td>" +
        "<td class='" + pnlClass(p.pnl) + "'>" + esc(money(p.pnl)) + "</td>" +
        "<td>" + esc(num(p.confidence, 0)) + "</td>" +
        "<td><button class='pa-btn danger' data-exit='" + esc(p.id) + "'>Exit</button></td>" +
        "</tr>";
    }).join("");
    tb.querySelectorAll("button[data-exit]").forEach(function (b) {
      b.addEventListener("click", function () {
        flash("Exit requested for " + esc(b.getAttribute("data-exit")));
        api("/exit", { id: b.getAttribute("data-exit") }).then(refresh);
      });
    });
  }

  function renderClosed(list) {
    var tb = $("paClosed").querySelector("tbody");
    list = list || [];
    if (!list.length) { tb.innerHTML = ""; $("paClosedEmpty").style.display = ""; return; }
    $("paClosedEmpty").style.display = "none";
    tb.innerHTML = list.map(function (c) {
      return "<tr>" +
        "<td>" + esc(c.underlying) + "</td>" +
        "<td>" + esc(c.symbol) + (c.option_type ? " " + esc(c.option_type) : "") + "</td>" +
        "<td>" + dirLabel(num(c.bias != null ? c.bias : c.dir, 0)) + "</td>" +
        "<td>" + esc(num(c.qty, 0)) + "</td>" +
        "<td>" + esc(num(c.entry, 0)) + "</td>" +
        "<td>" + esc(num(c.exit, 0)) + "</td>" +
        "<td class='" + pnlClass(c.pnl) + "'>" + esc(money(c.pnl)) + "</td>" +
        "<td class='mut'>" + (num(c.costs, 0) > 0 ? esc(money(c.costs)) : "-") + "</td>" +
        "<td>" + esc(c.reason) + "</td>" +
        "<td class='mut'>" + esc(c.scenario) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderUniverse(list) {
    var tb = $("paUniverse").querySelector("tbody");
    list = list || [];
    tb.innerHTML = list.map(function (u) {
      return "<tr>" +
        "<td>" + esc(u.name) + "</td>" +
        "<td>" + esc(u.kind) + "</td>" +
        "<td>" + esc(u.prefix) + "</td>" +
        "<td>" + esc(u.tradable) + "</td>" +
        "<td class='mut'>" + esc(u.securityId) + "</td>" +
        "<td class='mut'>" + esc(u.exchange) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderFactors(factors, weights) {
    var tb = $("paFactors").querySelector("tbody");
    var keys = Object.keys(factors || {});
    if (!keys.length) { tb.innerHTML = ""; $("paFactorsEmpty").style.display = ""; return; }
    $("paFactorsEmpty").style.display = "none";
    keys.sort(function (a, b) {
      return num((factors[b] || {}).count, 0) - num((factors[a] || {}).count, 0);
    });
    tb.innerHTML = keys.map(function (k) {
      var f = factors[k] || {};
      var c = num(f.count, 0), w = num(f.wins, 0);
      var wr = c > 0 ? (w * 100 / c) : 0;
      var wt = weights && weights[k] != null ? num(weights[k], 1) : 1;
      return "<tr>" +
        "<td>" + esc(k) + "</td>" +
        "<td>" + esc(c) + "</td>" +
        "<td>" + esc(w) + "</td>" +
        "<td>" + esc(wr.toFixed(1)) + "%</td>" +
        "<td class='" + pnlClass(f.pnl) + "'>" + esc(money(f.pnl)) + "</td>" +
        "<td class='" + (wt > 1 ? "pos" : (wt < 1 ? "neg" : "mut")) + "'>" + esc(wt.toFixed(2)) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderBacktestEmpty(msg, cols) {
    var a = $("paBtTbl").querySelector("tbody");
    var b = $("paBtScen").querySelector("tbody");
    if (a) a.innerHTML = "<tr><td colspan='" + cols + "' class='mut' style='text-align:center'>" + esc(msg) + "</td></tr>";
    if (b) b.innerHTML = "<tr><td colspan='5' class='mut' style='text-align:center'>" + esc(msg) + "</td></tr>";
  }

  function renderBacktest(d) {
    if (!d || !d.ok) {
      var err = (d && d.error) || "backtest failed";
      var box0 = $("paBtSummary");
      if (box0) box0.innerHTML = "<div class='neg' style='font-size:12px;'>" + esc(err) + "</div>";
      renderBacktestEmpty(err, 7);
      return;
    }
    var sum = (d && d.summary) || {};
    var box = $("paBtSummary");
    if (box) {
      var cards = [
        { k: "Trades", v: num(sum.trades, 0) },
        { k: "Win Rate", v: num(sum.winRate, 0) + "%" },
        { k: "Net P&L", v: money(sum.netPnl), cls: pnlClass(sum.netPnl) },
        { k: "Costs", v: money(sum.costs), cls: "neg" },
        { k: "Profit Factor", v: num(sum.profitFactor, 0) },
        { k: "Expectancy", v: money(sum.expectancy), cls: pnlClass(sum.expectancy) },
        { k: "Max DD", v: money(sum.maxDrawdown), cls: "neg" }
      ];
      box.innerHTML = '<div class="pa-grid">' + cards.map(function (c) {
        return '<div class="pa-stat"><div class="k">' + esc(c.k) + '</div><div class="v ' + (c.cls || "") + '">' + esc(c.v) + '</div></div>';
      }).join("") + '</div>';
    }
    var tb = $("paBtTbl").querySelector("tbody");
    tb.innerHTML = ((d && d.perInstrument) || []).map(function (r) {
      return "<tr>" +
        "<td>" + esc(r.name) + "</td>" +
        "<td>" + esc(r.kind) + "</td>" +
        "<td class='mut'>" + esc(num(r.bars, 0)) + "</td>" +
        "<td>" + esc(num(r.trades, 0)) + "</td>" +
        "<td>" + esc(num(r.winRate, 0)) + "%</td>" +
        "<td class='" + pnlClass(r.netPnl) + "'>" + esc(money(r.netPnl)) + "</td>" +
        "<td class='mut'>" + esc(money(r.costs)) + "</td>" +
        "</tr>";
    }).join("");
    if (!tb.innerHTML) tb.innerHTML = "<tr><td colspan='7' class='mut' style='text-align:center'>No trades produced (insufficient data or filters too strict)</td></tr>";
    var stb = $("paBtScen").querySelector("tbody");
    stb.innerHTML = ((sum && sum.byScenario) || []).map(function (r) {
      return "<tr>" +
        "<td>" + esc(r.scenario) + "</td>" +
        "<td>" + esc(num(r.trades, 0)) + "</td>" +
        "<td>" + esc(num(r.wins, 0)) + "</td>" +
        "<td>" + esc(num(r.winRate, 0)) + "%</td>" +
        "<td class='" + pnlClass(r.net) + "'>" + esc(money(r.net)) + "</td>" +
        "</tr>";
    }).join("");
    if (!stb.innerHTML) stb.innerHTML = "<tr><td colspan='5' class='mut' style='text-align:center'>No scenario breakdown</td></tr>";
  }

  function renderLogs(list) {
    var root = $("paLog");
    list = list || [];
    if (!list.length) { root.innerHTML = '<div class="mut">Log empty.</div>'; return; }
    root.innerHTML = list.map(function (l) {
      var lvl = String(l.level || "info").toLowerCase();
      var t = "";
      var ts = num(l.ts, 0);
      if (ts > 0) {
        var d = new Date((ts + 19800) * 1000);
        t = pad2(d.getUTCHours()) + ":" + pad2(d.getUTCMinutes()) + ":" + pad2(d.getUTCSeconds());
      }
      return '<div class="' + esc(lvl) + '">' + (t ? esc(t) + "  " : "") + esc(l.msg || l.message || "") + "</div>";
    }).join("");
  }

  function renderStatus(on, lastScan) {
    var pill = $("paStatus");
    if (pill) {
      pill.className = "pa-pill " + (on ? "on" : "off");
      pill.innerHTML = on ? "&#9679; ON" : "&#9679; OFF";
    }
    var btn = $("paToggle");
    if (btn) {
      btn.textContent = on ? "Engine OFF" : "Engine ON";
      btn.className = "pa-btn " + (on ? "" : "primary");
    }
    var meta = $("paMeta");
    if (meta) {
      if (lastScan) {
        var d = new Date(lastScan * 1000);
        meta.textContent = "Last scan: " + d.toLocaleTimeString("en-IN", { hour12: false });
      } else {
        meta.textContent = "Last scan: -";
      }
    }
  }

  function refresh() {
    return api("/snapshot").then(function (d) {
      if (!d || d.ok === false) return false;
      state.on = !!d.on;
      state.settings = d.settings || {};
      state.lastScan = num(d.lastScan, 0);
      if (!state.settingsBuilt) {
        buildSettings(state.settings);
        state.settingsBuilt = true;
      }
      renderStatus(state.on, state.lastScan);
      renderMarket(state.settings);
      renderStats(d.stats);
      renderSignals(d.signals);
      renderPositions(d.positions);
      renderClosed(d.closed);
      renderUniverse(d.universe);
      renderFactors(d.factors, d.weights);
      renderLogs(d.logs);
      markBoot(true, "UI ready (build v5)");
      return true;
    }).catch(function () { return false; /* server warming up */ });
  }

  // ----- wiring --------------------------------------------------------------
  function bind() {
    var toggle = $("paToggle");
    toggle.addEventListener("click", function () {
      var next = !state.on;
      state.on = next; // optimistic so the button always reacts
      renderStatus(next, state.lastScan);
      flash(next ? "Turning engine ON..." : "Turning engine OFF...");
      api("/toggle", { on: next }).then(function (r) {
        if (r && r.ok) {
          state.on = !!r.on;
          renderStatus(state.on, state.lastScan);
          flash(state.on ? "Engine ON" : "Engine OFF", state.on ? "pos" : "mut");
        } else {
          state.on = !next;
          renderStatus(state.on, state.lastScan);
          flash("Toggle failed", "neg");
        }
        refresh();
      }).catch(function () {
        state.on = !next;
        renderStatus(state.on, state.lastScan);
        flash("Toggle failed (network)", "neg");
      });
    });

    $("paScan").addEventListener("click", function () {
      flash("Scan requested...");
      api("/scan", {}).then(function () {
        if (marketOpen(state.settings)) {
          flash("Scan queued - readout updates in a few seconds", "pos");
        } else {
          flash("Market CLOSED - engine will not scan/trade now", "warn");
        }
        setTimeout(refresh, 1500);
      }).catch(function () { flash("Scan request failed", "neg"); });
    });

    $("paBacktest").addEventListener("click", function () {
      var msg = $("paBtMsg");
      if (msg) { msg.textContent = "Running 30-day walk-forward... (may take a few seconds)"; msg.className = "warn"; }
      flash("Backtest running...");
      api("/backtest", {}).then(function (d) {
        if (d && d.ok) {
          renderBacktest(d);
          var s = d.summary || {};
          if (msg) {
            msg.textContent = "Done: " + num(s.trades, 0) + " trades, net " + money(s.netPnl);
            msg.className = "pos";
          }
          flash("Backtest done", "pos");
        } else {
          if (msg) { msg.textContent = "Backtest failed: " + esc((d && d.error) || "unknown"); msg.className = "neg"; }
          flash("Backtest failed", "neg");
        }
      }).catch(function () {
        if (msg) { msg.textContent = "Backtest failed (network)."; msg.className = "neg"; }
        flash("Backtest failed (network)", "neg");
      });
    });

    $("paReset").addEventListener("click", function () {
      if (!confirm("Paper book reset karna hai? Open + closed trades clear ho jayenge.")) return;
      api("/reset", {}).then(function () {
        flash("Paper book reset", "warn");
        refresh();
      }).catch(function () { flash("Reset failed", "neg"); });
    });

    $("paSave").addEventListener("click", function () {
      var msg = $("paSaveMsg");
      api("/settings", collectSettings()).then(function (r) {
        if (r && r.ok) {
          if (r.settings) state.settings = r.settings;
          renderMarket(state.settings);
          if (msg) { msg.textContent = "Saved."; msg.className = "pos"; }
          flash("Settings saved", "pos");
        } else {
          if (msg) { msg.textContent = "Save failed."; msg.className = "neg"; }
          flash("Settings save failed", "neg");
        }
        setTimeout(function () { if (msg) msg.textContent = ""; }, 2500);
      }).catch(function () { flash("Settings save failed (network)", "neg"); });
    });
  }

  function startPolling() {
    if (pollTimer) return;
    pollTimer = setInterval(function () {
      if (visible()) refresh();
    }, 3000);
  }

  function boot() {
    bind();
    state.settingsBuilt = false;
    markBoot(true, "loading data...");
    refresh().then(function (ok) {
      if (!ok) markBoot(false, "cannot reach server - will retry");
      startPolling();
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
