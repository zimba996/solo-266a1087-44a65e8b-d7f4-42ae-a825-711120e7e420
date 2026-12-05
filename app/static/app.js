// 前端交互：中心开单明细行编辑器、任务/批次状态轮询与实际等待计时。
(function () {
  "use strict";

  // ------------------------------------------------------------ 开单明细编辑器
  function initOrderItemsEditor() {
    var tbody = document.getElementById("items-body");
    var addBtn = document.getElementById("add-item");
    var totalEl = document.getElementById("items-total");
    if (!tbody || !addBtn) return;

    function rowHtml() {
      var tr = document.createElement("tr");
      tr.className = "item-row";
      tr.innerHTML =
        '<td><input type="text" name="item_product_name" placeholder="商品名称（必填）" required></td>' +
        '<td style="width:130px"><input type="text" name="item_sku" placeholder="编码"></td>' +
        '<td style="width:90px"><input type="number" name="item_quantity" min="0" step="1" value="1"></td>' +
        '<td style="width:110px"><input type="number" name="item_unit_price" min="0" step="0.01" value="0.00"></td>' +
        '<td style="width:100px" class="num line-amount">0.00</td>' +
        '<td style="width:56px;text-align:center"><button type="button" class="btn btn-secondary btn-sm remove-row">删除</button></td>';
      return tr;
    }

    function recalc() {
      var total = 0;
      tbody.querySelectorAll("tr.item-row").forEach(function (tr) {
        var q = parseFloat(tr.querySelector('[name=item_quantity]').value) || 0;
        var p = parseFloat(tr.querySelector('[name=item_unit_price]').value) || 0;
        var amount = q * p;
        tr.querySelector(".line-amount").textContent = amount.toFixed(2);
        total += amount;
      });
      if (totalEl) totalEl.textContent = total.toFixed(2);
    }

    addBtn.addEventListener("click", function () {
      tbody.appendChild(rowHtml());
      recalc();
    });

    tbody.addEventListener("click", function (e) {
      var btn = e.target.closest(".remove-row");
      if (!btn) return;
      if (tbody.querySelectorAll("tr.item-row").length <= 1) {
        alert("至少保留一条明细。");
        return;
      }
      btn.closest("tr").remove();
      recalc();
    });
    tbody.addEventListener("input", recalc);

    var form = document.getElementById("order-form");
    if (form) {
      form.addEventListener("submit", function (e) {
        var valid = false;
        tbody.querySelectorAll("tr.item-row").forEach(function (tr) {
          var name = tr.querySelector('[name=item_product_name]').value.trim();
          var q = parseFloat(tr.querySelector('[name=item_quantity]').value) || 0;
          if (name && q > 0) valid = true;
        });
        if (!valid) {
          e.preventDefault();
          alert("请至少填写一条有效明细：商品名称 + 数量大于 0。");
        }
      });
    }
    recalc();
  }

  // ------------------------------------------------------------ 通用轮询
  function pollJson(url, intervalMs, onData, onDone) {
    var timer = null;
    var stopped = false;
    function tick() {
      fetch(url, { headers: { "Accept": "application/json" } })
        .then(function (r) { return r.json(); })
        .then(function (data) {
          if (stopped) return;
          var terminal = onData(data) === true;
          if (terminal) {
            stop();
            if (onDone) onDone(data);
          }
        })
        .catch(function () { /* 网络抖动下一轮继续 */ });
    }
    function stop() { stopped = true; if (timer) clearInterval(timer); }
    tick();
    timer = setInterval(tick, intervalMs);
    return { stop: stop };
  }

  function fmtMs(ms) {
    if (ms == null) return "—";
    if (ms < 1000) return ms + " ms";
    return (ms / 1000).toFixed(2) + " 秒";
  }

  // ------------------------------------------------------------ 任务页计时
  function initJobPage() {
    var box = document.getElementById("job-panel");
    if (!box) return;
    var uuid = box.getAttribute("data-job-uuid");
    var timerEl = document.getElementById("job-timer");
    var statusEl = document.getElementById("job-status-badge");
    var stepsEl = document.getElementById("job-steps");
    var resultEl = document.getElementById("job-result");
    var errorEl = document.getElementById("job-error");
    var enqueuedMs = parseInt(box.getAttribute("data-enqueued-ms"), 10) || 0;
    var startWall = Date.now();

    function liveTick() {
      if (!timerEl || timerEl.dataset.terminal === "1") return;
      var elapsed = enqueuedMs ? Date.now() - enqueuedMs : Date.now() - startWall;
      timerEl.textContent = (elapsed / 1000).toFixed(2) + " 秒";
    }
    setInterval(liveTick, 100);
    liveTick();

    function setStep(stepName, state, timeText) {
      var step = stepsEl && stepsEl.querySelector('[data-step="' + stepName + '"]');
      if (!step) return;
      step.classList.remove("done", "running");
      if (state) step.classList.add(state);
      var t = step.querySelector(".time");
      if (t && timeText) t.textContent = timeText;
    }

    pollJson("/jobs/" + encodeURIComponent(uuid) + "/status", 600, function (data) {
      if (!data.found) return true;
      var job = data.job;
      if (statusEl) {
        statusEl.textContent = { queued: "排队中", running: "处理中", succeeded: "已完成", failed: "失败" }[job.status] || job.status;
        statusEl.className = "badge badge-" + job.status;
      }
      if (job.enqueued_at) setStep("enqueue", "done", job.enqueued_at);
      if (job.started_at) {
        setStep("start", job.status === "running" ? "running" : "done", job.started_at);
      }
      if (job.status === "succeeded" || job.status === "failed") {
        timerEl.dataset.terminal = "1";
        timerEl.textContent = fmtMs(job.total_wait_ms);
        timerEl.title = "提交到完成的实际等待时长（含排队 " + fmtMs(job.queue_wait_ms) + " + 处理 " + fmtMs(job.process_ms) + "）";
        setStep("finish", job.status === "succeeded" ? "done" : "", job.finished_at || "");
        if (job.status === "succeeded") {
          if (resultEl) {
            resultEl.hidden = false;
            resultEl.innerHTML = renderJobResult(job.kind, job.result_obj || {});
          }
        } else if (errorEl) {
          errorEl.hidden = false;
          errorEl.textContent = job.error || "任务失败";
        }
        return true;
      }
      return false;
    }, function () {
      // 终态后稍作停留，让 DOM 渲染完成
      document.body.setAttribute("data-job-finished", "1");
    });
  }

  function renderJobResult(kind, r) {
    if (kind === "create_order" && r.order_id) {
      return '<div class="alert-box alert-info">✅ 中心订单已创建：单号 <strong class="mono">' +
        escapeHtml(r.order_no) + "</strong>，金额 ¥" + Number(r.total_amount || 0).toFixed(2) +
        "，明细 " + (r.item_count || 0) + " 条。" +
        ' <a class="btn btn-primary btn-sm mt-2" href="/orders/' + r.order_id + '">查看订单</a>' +
        ' <a class="btn btn-secondary btn-sm mt-2" href="/orders/new">再开一单</a></div>';
    }
    if (kind === "merge" && r.batch_id) {
      return '<div class="alert-box alert-info">✅ 合库批次 #' + r.batch_id + ' 已完成：迁入订单 ' +
        (r.inserted_orders || 0) + " 张、明细 " + (r.inserted_items || 0) + " 条、换号 " +
        (r.renumbered || 0) + ' 张。<a class="btn btn-primary btn-sm mt-2" href="/batches/' +
        r.batch_id + '">查看单号对照</a></div>';
    }
    return '<pre class="mono small">' + escapeHtml(JSON.stringify(r, null, 2)) + "</pre>";
  }

  // ------------------------------------------------------------ 批次页轮询
  function initBatchPage() {
    var box = document.getElementById("batch-panel");
    if (!box) return;
    var batchId = box.getAttribute("data-batch-id");
    var timerEl = document.getElementById("batch-timer");
    var badgeEl = document.getElementById("batch-status-badge");
    var progressEl = document.getElementById("batch-progress-text");
    var startMs = Date.now();

    function live() {
      if (!timerEl || timerEl.dataset.terminal === "1") return;
      timerEl.textContent = ((Date.now() - startMs) / 1000).toFixed(1) + " s";
    }
    setInterval(live, 200);

    pollJson("/batches/" + encodeURIComponent(batchId) + "/status", 800, function (data) {
      if (!data.found) return true;
      var b = data.batch;
      if (badgeEl) {
        badgeEl.textContent = { queued: "排队中", processing: "合库中", succeeded: "已完成", failed: "失败" }[b.status] || b.status;
        badgeEl.className = "badge badge-" + b.status;
      }
      if (progressEl) {
        progressEl.textContent = b.message || (b.status === "processing"
          ? "正在单事务迁入订单与明细，期间开单请求会在队列中等候……"
          : "已提交，等待 worker 调度……");
      }
      if (b.status === "succeeded" || b.status === "failed") {
        timerEl.dataset.terminal = "1";
        if (timerEl) timerEl.textContent = b.finished_at || "完成";
        // 终态后刷新页面以渲染对照表 / 错误详情
        setTimeout(function () { window.location.reload(); }, 700);
        return true;
      }
      return false;
    });
  }

  function escapeHtml(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  document.addEventListener("DOMContentLoaded", function () {
    initOrderItemsEditor();
    initJobPage();
    initBatchPage();
  });
})();
