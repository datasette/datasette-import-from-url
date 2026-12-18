(() => {
  const route = /^#import-from-url(?:\?(.*))?$/;
  let activeModal;

  // The page and its permission-checked action determine the destination.
  // Only carry editable settings across the two steps, never headers or tokens.
  function linkOptions(query, existing) {
    const options = new URLSearchParams(query);
    const fields = existing ? ["upsert"] : ["table_name", "pk"];
    fields.push("url", "format", "json_key", "skip");
    for (const key of new Set(options.keys())) {
      if (fields.includes(key) || key.startsWith("name.") || (!existing && key.startsWith("type.")))
        continue;
      options.delete(key);
    }
    return options;
  }

  function bindLink(form, options, signal) {
    let hash = location.hash;
    let timeout;
    function update() {
      clearTimeout(timeout);
      // Don't let a delayed edit overwrite Back, Forward or another dialog.
      if (signal.aborted || !form.isConnected || location.hash !== hash) return;
      const next = "#import-from-url" + (options.size ? "?" + options : "");
      if (hash !== next) {
        history.replaceState(history.state, "", next);
        hash = location.hash;
      }
    }
    // Field handlers update options immediately. Batch address bar updates
    // while typing, then flush when leaving the field or copying the link.
    form.addEventListener("input", () => {
      clearTimeout(timeout);
      timeout = setTimeout(update, 600);
    });
    form.addEventListener("change", update);
    form.addEventListener("submit", update);
    window.addEventListener("blur", update, { signal });
    signal.addEventListener("abort", () => clearTimeout(timeout));
    update();
  }

  function readHeaders(text, url) {
    const headers = Object.create(null);
    const names = new Set();
    if (text.trim() && new URL(url).protocol !== "https:") {
      throw new Error("Use an HTTPS URL to send custom headers.");
    }
    for (const line of text.split("\n")) {
      if (!line.trim()) continue;
      const colon = line.indexOf(":");
      const name = line.slice(0, colon).trim();
      if (colon < 1 || !name || names.has(name.toLowerCase())) {
        throw new Error("Enter one header per line with a unique name followed by a colon and its value.");
      }
      names.add(name.toLowerCase());
      headers[name] = line.slice(colon + 1).trim();
    }
    return headers;
  }

  async function request(url, signal, body) {
    const response = await fetch(url, {
      signal,
      mode: "same-origin",
      redirect: "error",
      cache: "no-store",
      method: body ? "POST" : "GET",
      headers: body ? { "Content-Type": "application/json" } : {},
      body: JSON.stringify(body),
    });
    const data = await response.json().catch(() => null);
    if (!response.ok || !data) {
      throw new Error(data?.error || `Request failed (HTTP ${response.status}).`);
    }
    return data;
  }

  function destinationOptions(select, name, targets, lazy) {
    const match = targets.get(name?.toLowerCase());
    function populate() {
      const selected = select.value;
      select.replaceChildren();
      for (const { option } of targets.values()) select.add(option.cloneNode(true));
      select.add(new Option("Skip column", ""));
      select.value = selected;
    }
    select.add(match ? match.option.cloneNode(true) : new Option("Skip column", ""));
    // Avoid creating millions of options when both source and target are wide.
    if (lazy) {
      select.onfocus = populate;
      select.onblur = () => select.replaceChildren(select.selectedOptions[0]);
    } else {
      populate();
    }
  }

  function previewTable(table, pk, data, options, warnings) {
    const { columns, rows, target_columns: targets, pk: suggested } = data;
    const skipped = new Set(options.getAll("skip"));
    const sources = new Set(columns.map((c) => c.name));
    for (const [key, value] of options) {
      if (key !== "skip" && !key.startsWith("name.") && !key.startsWith("type.")) continue;
      const source = key === "skip" ? value : key.slice(key.indexOf(".") + 1);
      if (!sources.has(source)) warnings.add(`No source column “${source}”.`);
    }
    table.replaceChildren();
    const head = table.createTHead().insertRow();
    const body = table.createTBody();
    const destinations = new Map();
    for (const target of targets || []) {
      const details = [target.type, target.pk && "primary key", target.required && "required"].filter(
        Boolean,
      );
      const label = target.name + (details.length ? ` (${details.join(", ")})` : "");
      destinations.set(target.name.toLowerCase(), { ...target, option: new Option(label, target.name) });
    }
    const controls = columns.map(({ name, type }) => {
      const th = document.createElement("th");
      th.scope = "col";
      head.append(th);
      const select = document.createElement("select");
      const input = document.createElement("input");
      const mapped = options.get("name." + name);
      if (targets) {
        th.textContent = name;
        select.setAttribute("aria-label", `Destination for ${name}`);
        const target = skipped.has(name) ? null : mapped ?? name;
        destinationOptions(select, target, destinations, columns.length * targets.length > 20000);
        if (mapped !== null && target !== null && !select.value) {
          warnings.add(`No destination “${mapped}” for “${name}”.`);
        }
      } else {
        input.value = mapped ?? name;
        input.size = 10;
        input.maxLength = 1024;
        input.title = `Source column “${name}”`;
        input.required = true;
        input.spellcheck = false;
        input.setAttribute("aria-label", `Name for ${name}`);
        input.oninput = () => {
          options.set("name." + name, input.value);
          updateKeys();
        };
        th.append(input);
        select.setAttribute("aria-label", `Type for ${name}`);
        for (const type of ["text", "integer", "float"]) select.add(new Option(type, type));
        select.add(new Option("Skip column", ""));
        const requested = options.get("type." + name);
        select.value = requested ?? type;
        if (!select.value) {
          warnings.add(`Unknown type for “${name}”.`);
          select.value = type;
        }
        if (skipped.has(name)) select.value = "";
      }
      th.append(select);
      return { source: name, input, select };
    });

    // Track the key by source position so renaming a column preserves the selection.
    function updateKeys() {
      const selected = pk.value;
      const names = new Set();
      pk.replaceChildren();
      controls.forEach(({ input, select }, i) => {
        if (!select.value) return;
        const name = input.value.trim();
        names.add(name.toLowerCase());
        pk.add(new Option(name || `Column ${i + 1}`, String(i)));
      });
      let automatic = "id";
      while (names.has(automatic)) automatic += "_";
      pk.prepend(new Option(`Add ${automatic} (integer primary key)`, ""));
      pk.value = selected;
      if (pk.selectedIndex < 0) pk.value = "";
    }

    for (const row of rows) {
      const tr = body.insertRow();
      for (const { name } of columns) {
        const cell = tr.insertCell();
        const value = Object.hasOwn(row, name) ? row[name] : null;
        if (value == null) {
          cell.className = "ifu-null";
          cell.textContent = "NULL";
        } else {
          const text = typeof value === "object" ? JSON.stringify(value) : String(value);
          cell.textContent = text.length > 240 ? text.slice(0, 240) + "…" : text;
        }
      }
    }

    controls.forEach(({ source, input, select }, i) => {
      function showSkipped() {
        input.disabled = !select.value;
        for (const row of table.rows) row.cells[i].classList.toggle("ifu-skip", !select.value);
      }
      showSkipped();
      select.onchange = () => {
        if (select.value) {
          options.delete("skip", source);
          options.set((targets ? "name." : "type.") + source, select.value);
        } else {
          options.append("skip", source);
          if (!targets && pk.value === String(i)) options.set("pk", "");
        }
        showSkipped();
        if (!targets) updateKeys();
      };
    });
    if (!targets) {
      updateKeys();
      const key = options.get("pk") ?? suggested;
      const index = controls.findIndex((c) => c.source === key && c.select.value);
      if (key && index < 0 && options.has("pk")) warnings.add(`Cannot use “${key}” as primary key.`);
      pk.value = !key || index < 0 ? "" : String(index);
      pk.onchange = () => options.set("pk", controls[pk.value]?.source ?? "");
    }

    return (upsert) => {
      const columns = [];
      const names = new Set();
      for (const { source, input, select } of controls) {
        if (!select.value) continue;
        const target = destinations.get(select.value.toLowerCase());
        const name = target ? target.name : input.value.trim();
        if (!name) throw new Error("Each imported column needs a name.");
        if (names.has(name.toLowerCase())) throw new Error(`More than one column maps to “${name}”.`);
        names.add(name.toLowerCase());
        columns.push({ source, name, type: target ? target.type : select.value });
      }
      if (!columns.length) throw new Error("Choose at least one column to import.");
      const missing = targets?.filter(
        (t) => (t.required || (upsert && t.pk)) && !names.has(t.name.toLowerCase()),
      );
      if (missing?.length)
        throw new Error("Map the required columns " + missing.map((t) => t.name).join(", ") + ".");
      return { columns, pk: targets || !pk.value ? null : controls[pk.value].input.value.trim(), upsert };
    };
  }

  function openImport(button, query) {
    const { importFromUrl: base, database, table = null } = button.dataset;
    const options = linkOptions(query, table !== null);
    const modal = DatasetteModal.create();
    const dialog = modal.dialog;
    dialog.className = "import-from-url";
    dialog.setAttribute("aria-labelledby", "ifu-title");
    dialog.innerHTML = `
      <div class="modal-header">
        <h2 class="modal-title" id="ifu-title">Import from URL</h2>
        <span class="modal-meta"></span>
      </div>
      <div class="modal-body">
        <form id="ifu-form" autocomplete="off">
          <fieldset class="ifu-source">
            <label>URL
              <input type="url" required placeholder="https://example.com/data.csv" spellcheck="false" autocapitalize="none" aria-describedby="ifu-help">
            </label>
            <p id="ifu-help">The preview stops at 20 rows or 1 MB, whichever comes first.</p>
            <label class="ifu-share"><input type="checkbox"> Include the source URL in the address bar</label>
            <div class="ifu-pair">
              <label>Format
                <select class="ifu-format">
                  <option value="auto">Auto-detect</option>
                  <option value="csv">CSV</option>
                  <option value="tsv">TSV</option>
                  <option value="json">JSON</option>
                </select>
              </label>
              <label>JSON array key (optional)
                <input class="ifu-key" placeholder="e.g. results" spellcheck="false" autocapitalize="none">
              </label>
            </div>
            <details>
              <summary>Custom HTTP headers</summary>
              <p id="ifu-headers-help">Enter one header per line. Use an HTTPS source URL.</p>
              <textarea rows="3" aria-label="Custom HTTP headers" aria-describedby="ifu-headers-help" placeholder="Authorization: Bearer …" autocomplete="off" spellcheck="false" autocapitalize="none"></textarea>
            </details>
          </fieldset>
          <fieldset class="ifu-preview" hidden disabled>
            <p class="ifu-summary" aria-live="polite" tabindex="-1"></p>
            <div class="ifu-pair">
              <label>Table name<input class="ifu-name" required maxlength="1024" spellcheck="false"></label>
              <label>Primary key<select class="ifu-pk"></select></label>
            </div>
            <label hidden><input type="checkbox" class="ifu-upsert"> Update rows with matching primary keys (upsert)</label>
            <p class="ifu-hint"></p>
            <div class="ifu-scroll" tabindex="0" role="region" aria-label="Preview rows">
              <table aria-label="Data preview"></table>
            </div>
          </fieldset>
        </form>
        <div class="ifu-job" hidden>
          <strong role="status"></strong>
          <progress aria-label="Import progress"></progress>
          <p>You can close this dialog. The import will continue in the background.</p>
        </div>
        <p class="ifu-error" hidden role="alert" tabindex="-1"></p>
      </div>
      <div class="modal-footer">
        <button class="modal-btn modal-btn-ghost ifu-back" hidden>Back</button>
        <button class="modal-btn modal-btn-ghost ifu-close">Cancel</button>
        <button class="modal-btn modal-btn-primary" type="submit" form="ifu-form">Preview rows</button>
        <a class="modal-btn modal-btn-primary" hidden>View table</a>
      </div>`;

    const find = (selector) => dialog.querySelector(selector);
    const source = find(".ifu-source");
    const preview = find(".ifu-preview");
    const url = find("input[type=url]");
    const includeUrl = find(".ifu-share input");
    const format = find(".ifu-format");
    const key = find(".ifu-key");
    const name = find(".ifu-name");
    const upsert = find(".ifu-upsert");
    const submit = find("[type=submit]");
    const back = find(".ifu-back");
    const close = find(".ifu-close");
    const error = find(".ifu-error");
    const job = find(".ifu-job");
    const controller = new AbortController();
    let timer, original, token, readColumns;
    find(".modal-meta").textContent = table === null ? database : `${database}.${table}`;
    url.value = options.get("url") || "";
    includeUrl.checked = !!url.value;
    // A pasted source may be a private signed URL. Keep it out of browser
    // history unless the user chooses to include it.
    function syncUrl() {
      if (includeUrl.checked && url.value) options.set("url", url.value);
      else options.delete("url");
    }
    url.oninput = includeUrl.onchange = syncUrl;
    format.value = options.get("format") || "auto";
    if (!format.value) format.value = "auto";
    key.value = options.get("json_key") || "";
    function syncFormat() {
      key.parentElement.hidden = ["csv", "tsv"].includes(format.value);
      if (format.value === "auto") options.delete("format");
      else options.set("format", format.value);
      if (!key.parentElement.hidden && key.value) options.set("json_key", key.value);
      else options.delete("json_key");
    }
    key.oninput = format.onchange = syncFormat;
    syncFormat();
    name.oninput = () => options.set("table_name", name.value);

    function showError(message) {
      error.textContent = message;
      error.hidden = false;
      error.focus();
    }

    function showPreview(show) {
      dialog.classList.toggle("ifu-wide", show);
      source.hidden = source.disabled = show;
      preview.hidden = preview.disabled = back.hidden = !show;
      submit.textContent = show ? "Start import" : "Preview rows";
      error.hidden = true;
      find(".modal-body").scrollTop = 0;
      (show ? (table === null ? name : find(".ifu-summary")) : url).focus();
    }

    function display(data) {
      token = data.token;
      const warnings = new Set();
      name.value = options.get("table_name") ?? data.table_name;
      find(".ifu-preview .ifu-pair").hidden = name.disabled = table !== null;
      const count = data.rows.length;
      const parts = [
        data.format.toUpperCase(),
        `${data.limited ? "First " : ""}${count} ${count === 1 ? "row" : "rows"}`,
      ];
      if (data.json_key != null) {
        parts.push(`Array “${data.json_key}”`);
        parts.push("Use Back to choose a different array.");
      }
      find(".ifu-summary").textContent = parts.join(" · ");
      upsert.parentElement.hidden = !data.can_upsert;
      const requested = ["1", "true"].includes(options.get("upsert"));
      upsert.checked = data.can_upsert && requested;
      if (requested && !data.can_upsert) warnings.add("Upsert is unavailable for this table.");
      const hint = find(".ifu-hint");
      if (table === null) {
        hint.textContent = "Rename columns, check their types or skip them.";
        if (data.format === "json" && data.limited)
          hint.textContent += " New keys found later will add columns.";
      } else {
        const updateHint = () => {
          hint.textContent = upsert.checked
            ? "Map every primary key column. Datasette will update matching rows and insert new ones."
            : "Map each column or skip it. If a primary key already exists, no rows will be imported.";
        };
        upsert.onchange = () => {
          if (upsert.checked) options.set("upsert", "1");
          else options.delete("upsert");
          updateHint();
        };
        updateHint();
      }
      readColumns = previewTable(find("table"), find(".ifu-pk"), data, options, warnings);
      showPreview(true);
      if (warnings.size) showError([...warnings].join(" ") + " Review the import settings.");
    }

    async function poll(statusUrl, retries = 0) {
      const status = find("[role=status]");
      try {
        const data = await request(statusUrl, controller.signal);
        const { row_count: count } = data;
        const rows = `${count.toLocaleString()} ${count === 1 ? "row" : "rows"}`;
        const done = ["completed", "failed", "cancelled"].includes(data.status);
        status.textContent = {
          pending: "Waiting to start…",
          running: `Read ${rows}…`,
          writing: `Saving ${rows}…`,
          completed: `Imported ${rows}.`,
          failed: "Import failed.",
          cancelled: "Import cancelled.",
        }[data.status];
        if (done) {
          find("progress").hidden = find(".ifu-job p").hidden = true;
          if (data.error) showError(data.error);
          if (data.status === "completed" && data.table_url) {
            const target = new URL(data.table_url, location.href);
            if (target.origin === location.origin) {
              find("a").href = target.href;
              find("a").hidden = false;
            }
          }
          return;
        }
      } catch (e) {
        if (controller.signal.aborted) return;
        if (retries === 3) {
          status.textContent = "Could not check progress. The import may still be running.";
          find("progress").hidden = find(".ifu-job p").hidden = true;
          showError(e.message);
          return;
        }
        status.textContent = "Could not check progress. Retrying…";
        timer = setTimeout(poll, 2000, statusUrl, retries + 1);
        return;
      }
      if (!controller.signal.aborted) timer = setTimeout(poll, 1000, statusUrl);
    }

    find("form").onsubmit = async (event) => {
      event.preventDefault();
      if (submit.disabled || submit.hidden) return;
      error.hidden = true;
      const starting = !preview.hidden;
      const active = starting ? preview : source;
      submit.disabled = back.disabled = active.disabled = true;
      modal.busy = close.disabled = starting;
      const label = submit.textContent;
      submit.textContent = starting ? "Starting…" : "Fetching preview…";
      try {
        if (!starting) {
          original = {
            database,
            table,
            url: url.value,
            headers: readHeaders(find("textarea").value, url.value),
            format: format.value,
            json_key: key.parentElement.hidden ? null : key.value || null,
          };
          display(await request(base + "/preview", controller.signal, original));
        } else {
          const data = await request(base + "/start", controller.signal, {
            ...original,
            token,
            table_name: table ?? name.value.trim(),
            ...readColumns(upsert.checked),
          });
          original = readColumns = token = null;
          find("form").reset();
          find("form").remove();
          dialog.classList.remove("ifu-wide");
          back.hidden = submit.hidden = true;
          close.textContent = "Close";
          job.hidden = false;
          find("[role=status]").textContent = "Waiting to start…";
          poll(data.status_url);
        }
      } catch (e) {
        active.disabled = false;
        submit.textContent = label;
        showError(e.message);
      } finally {
        modal.busy = close.disabled = submit.disabled = back.disabled = false;
        if (!job.hidden) close.focus();
      }
    };
    back.onclick = () => showPreview(false);
    close.onclick = () => modal.requestClose();
    document.body.append(modal);
    bindLink(find("form"), options, controller.signal);
    dialog.addEventListener("close", () => {
      controller.abort();
      clearTimeout(timer);
      modal.remove();
      if (activeModal !== modal) return;
      activeModal = null;
      if (route.test(location.hash)) {
        history.replaceState(history.state, "", location.pathname + location.search);
      }
    });
    modal.show({ returnFocusTo: button, initialFocus: url });
    // Show the source host even if the URL is wider than the field.
    if (url.value) url.setSelectionRange(0, 0);
    return modal;
  }

  document.addEventListener("DOMContentLoaded", () => {
    const button = document.querySelector(".actions-menu-links button[data-import-from-url]");
    if (!button || !window.DatasetteModal) return;
    button.setAttribute("aria-haspopup", "dialog");
    button.addEventListener("click", () => {
      location.hash = "import-from-url";
    });
    function render() {
      const match = route.exec(location.hash);
      activeModal?.close({ restoreFocus: false });
      activeModal = match ? openImport(button, match[1]) : null;
    }
    window.addEventListener("hashchange", render);
    render();
  });
})();
