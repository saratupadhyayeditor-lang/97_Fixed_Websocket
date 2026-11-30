// Client Connect tab: connect the algo to a client.
//
// The operator enters the client id + access token shown by the `algo-client`
// app; this authenticates the browser session as that client via
// `/api/client/login` (same origin, so the session cookie is set correctly).
//
// Handoff: a generated client app's "Connect" button opens
// `<server>/#clientconnect&cid=..&tok=..`. On load we switch to this tab,
// prefill, log in and then reload into the authenticated app.

export function bootClientConnect() {
  const root = document.getElementById("tab-clientconnect");
  if (!root) return;
  const $ = (id) => document.getElementById(id);

  function setMsg(kind, text) {
    const el = $("ccConnectMsg");
    if (!el) return;
    el.className = "cc-msg" + (kind ? " " + kind : "");
    el.textContent = text;
  }

  async function connect(reloadOnSuccess) {
    const cid = $("ccConnectCid").value.trim();
    const tok = $("ccConnectTok").value.trim();
    if (!cid || !tok) {
      setMsg("err", "Client ID aur Access Token dono chahiye.");
      return;
    }
    setMsg("", "Connecting...");
    try {
      const r = await fetch("/api/client/login", {
        method: "POST",
        credentials: "same-origin",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ client_id: cid, access_token: tok }),
      });
      let j = {};
      try { j = await r.json(); } catch (_) {}
      if (r.ok && j.ok) {
        setMsg("ok",
          "Connected as " + cid + " (session " + (j.expires_in || 0) + "s). Algo ab is client se jud gaya.");
        $("ccConnectTok").value = "";
        if (reloadOnSuccess) {
          // Drop the secret from the address bar, then reload authenticated.
          try { history.replaceState(null, "", location.pathname + location.search); } catch (_) {}
          setTimeout(function () { location.reload(); }, 500);
        }
      } else {
        setMsg("err", j.error || ("connect failed (HTTP " + r.status + ")"));
      }
    } catch (e) {
      setMsg("err", "Server tak nahi pahuncha: " + e);
    }
  }

  function parseHandoff() {
    var h = (location.hash || "").replace(/^#/, "");
    if (!h || h.indexOf("clientconnect") !== 0) return null;
    var rest = h.slice("clientconnect".length).replace(/^[&?]/, "");
    if (!rest) return null;
    var p = new URLSearchParams(rest);
    var cid = p.get("cid");
    var tok = p.get("tok");
    if (!cid || !tok) return null;
    return { cid: cid, tok: tok };
  }

  function runHandoff() {
    var h = parseHandoff();
    if (!h) return;
    var tabBtn = document.querySelector('.tab-btn[data-tab="clientconnect"]');
    if (tabBtn) tabBtn.click();
    $("ccConnectCid").value = h.cid;
    $("ccConnectTok").value = h.tok;
    connect(true);
  }

  const btn = $("ccConnectBtn");
  if (btn) btn.addEventListener("click", function () { connect(false); });

  // Wait until the tab switcher (registered later in the module) is wired.
  setTimeout(runHandoff, 80);
}
