/* ==========================================================================
   TailorBooking — Frontend API & UI Utilities
   ========================================================================== */

const TB = {
  async api(url, options = {}) {
    const config = {
      method: options.method || "GET",
      headers: {
        "Content-Type": "application/json",
        ...(options.headers || {}),
      },
      credentials: "same-origin",
    };
    if (options.body !== undefined) {
      config.body = typeof options.body === "string" ? options.body : JSON.stringify(options.body);
    }
    let response;
    try {
      response = await fetch(url, config);
    } catch (err) {
      throw new Error("Network error: Could not reach the TailorBooking server.");
    }
    const contentType = response.headers.get("content-type") || "";
    const data = contentType.includes("application/json")
      ? await response.json()
      : { error: await response.text() };

    if (!response.ok) {
      throw new Error(data.error || `Request failed (${response.status})`);
    }
    return data;
  },

  toast(message, type = "info", duration = 4200) {
    let container = document.getElementById("toastContainer");
    if (!container) {
      container = document.createElement("div");
      container.id = "toastContainer";
      container.className = "toast-container";
      document.body.appendChild(container);
    }
    const icons = { success: "✓", error: "!", sns: "✉", info: "i" };
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.innerHTML = `<strong style="opacity:0.9">${icons[type] || "i"}</strong><span>${TB.escape(message)}</span>`;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateX(14px)";
      el.style.transition = "all 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, duration);
  },

  escape(value) {
    const div = document.createElement("div");
    div.textContent = value == null ? "" : String(value);
    return div.innerHTML;
  },

  currency(amount) {
    const num = Number(amount || 0);
    return new Intl.NumberFormat("en-IN", {
      style: "currency",
      currency: "INR",
      maximumFractionDigits: 0,
    }).format(num);
  },

  formatDateTime(iso) {
    if (!iso) return "—";
    try {
      return new Date(iso).toLocaleString("en-IN", {
        day: "2-digit",
        month: "short",
        year: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch {
      return iso;
    }
  },

  badgeClass(status) {
    const map = {
      Confirmed: "badge-sage",
      Completed: "badge-sage",
      Delivered: "badge-sage",
      Resolved: "badge-sage",
      Paid: "badge-sage",
      SENT: "badge-sage",
      Available: "badge-sage",
      Pending: "badge-amber",
      Scheduled: "badge-slate",
      "Ready for Pickup": "badge-gold",
      "Ready for Delivery": "badge-gold",
      "Trial Ready": "badge-gold",
      SIMULATED: "badge-gold",
      "Deposit Paid": "badge-gold",
      Express: "badge-gold",
      "Order Placed": "badge-slate",
      Measured: "badge-slate",
      Cutting: "badge-slate",
      Stitching: "badge-slate",
      Finishing: "badge-slate",
      Dispatched: "badge-slate",
      "In Progress": "badge-slate",
      Rescheduled: "badge-amber",
      Open: "badge-amber",
      Cancelled: "badge-terra",
      FAILED: "badge-terra",
      Urgent: "badge-terra",
      Unpaid: "badge-neutral",
    };
    return map[status] || "badge-neutral";
  },

  renderStepper(currentStage) {
    const stages = [
      "Order Placed",
      "Measured",
      "Cutting",
      "Stitching",
      "Trial Ready",
      "Finishing",
      "Ready for Delivery",
      "Delivered",
    ];
    if (currentStage === "Cancelled") {
      return `<div class="alert alert-danger" style="margin:0.75rem 0">This order has been cancelled.</div>`;
    }
    const idx = stages.indexOf(currentStage);
    return `
      <div class="stepper">
        ${stages
          .map((stage, i) => {
            const cls = i < idx ? "done" : i === idx ? "current" : "";
            const mark = i < idx ? "✓" : i + 1;
            return `
              <div class="step-node ${cls}">
                <div class="step-dot">${mark}</div>
                <div class="step-label">${TB.escape(stage)}</div>
              </div>`;
          })
          .join("")}
      </div>
    `;
  },

  openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  },

  closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  },

  initTabs(containerSelector = document) {
    const buttons = containerSelector.querySelectorAll(".tab-btn[data-tab]");
    buttons.forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.tab;
        const root = btn.closest("[data-tabs-root]") || document;
        root.querySelectorAll(".tab-btn[data-tab]").forEach((b) => b.classList.remove("active"));
        root.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        const panel = root.querySelector(`#tab-${target}`);
        if (panel) panel.classList.add("active");
      });
    });
  },

  async logout() {
    try {
      await TB.api("/api/auth/logout", { method: "POST" });
      window.location.href = "/";
    } catch (err) {
      TB.toast(err.message, "error");
    }
  },
};

document.addEventListener("DOMContentLoaded", () => {
  const toggle = document.getElementById("navToggle");
  const links = document.getElementById("navLinks");
  if (toggle && links) {
    toggle.addEventListener("click", () => links.classList.toggle("open"));
  }

  document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
    backdrop.addEventListener("click", (e) => {
      if (e.target === backdrop) backdrop.classList.remove("open");
    });
  });

  document.querySelectorAll("[data-close-modal]").forEach((btn) => {
    btn.addEventListener("click", () => TB.closeModal(btn.dataset.closeModal));
  });

  const logoutBtn = document.getElementById("logoutBtn");
  if (logoutBtn) logoutBtn.addEventListener("click", TB.logout);

  TB.initTabs();
});
