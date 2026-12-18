(() => {
  const route = /^#import-from-url(?:\?(.*))?$/;
  const metadataKeys = ["source", "source_url", "title", "description", "license", "license_url", "about", "about_url"];
  let activeModal;

  // The page and its permission-checked action determine the destination.
  // Only carry editable settings across the two steps, never headers or tokens.
  function linkOptions(query, existing) {
    const options = new URLSearchParams(query);
    const fields = existing ? ["upsert"] : ["table_name", "pk"];
    fields.push("url", "format", "json_key", "skip", "unpack", ...metadataKeys.map((key) => "metadata." + key));
    const expected = options.get("expected_rows");
    if (/^[1-9]\d*$/.test(expected) && Number.isSafeInteger(Number(expected))) {
      fields.push("expected_rows");
    }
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

  function readHeaders(text) {
    const headers = Object.create(null);
    const names = new Set();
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

  // Keep the link identifier (parent.key) separate from the editable SQLite
  // name. Allocate both before toggling so selection order doesn't matter.
  function unpackGroups(data) {
    const groups = new Map();
    const names = new Set(data.columns.map((c) => c.name.toLowerCase()));
    const refs = new Set(data.columns.map((c) => c.name));
    const counts = new Map();
    for (const fields of Object.values(data.unpack)) {
      for (const key of Object.keys(fields)) {
        const lower = key.trim().toLowerCase();
        counts.set(lower, (counts.get(lower) || 0) + 1);
      }
    }
    for (const { name: parent } of data.columns) {
      if (!Object.hasOwn(data.unpack, parent)) continue;
      const fields = [];
      for (const [key, type] of Object.entries(data.unpack[parent])) {
        const ref = parent + "." + key;
        let name = ref;
        for (let n = 2; refs.has(name); n++) name = ref + "_" + n;
        refs.add(name);
        let base = key.trim();
        const lower = base.toLowerCase();
        if (!base || counts.get(lower) > 1 || names.has(lower)) {
          base = parent + "_" + (base || "value");
        }
        base = base.replace(/[\0\r\n]/g, "_").trim().slice(0, 1024);
        let suggestedName = base;
        for (let n = 2; names.has(suggestedName.toLowerCase()); n++) {
          const suffix = "_" + n;
          suggestedName = base.slice(0, 1024 - suffix.length) + suffix;
        }
        names.add(suggestedName.toLowerCase());
        fields.push({ name, parent, key, suggestedName, type });
      }
      groups.set(parent, fields);
    }
    return groups;
  }

  function expandedPreview(data, groups, expanded) {
    const columns = [];
    for (const column of data.columns) {
      columns.push(column);
      if (!expanded.has(column.name) || !groups.has(column.name)) continue;
      // Only for display. The server extracts the actual values while streaming.
      const objects = data.rows.map((row) => {
        const value = Object.hasOwn(row, column.name) ? row[column.name] : null;
        return typeof value === "string" ? (value.trim() ? JSON.parse(value.trim()) : null) : value;
      });
      for (const field of groups.get(column.name)) {
        const values = objects.map((obj) => obj && Object.hasOwn(obj, field.key) ? obj[field.key] : null);
        columns.push({ ...field, values });
      }
    }
    return { ...data, columns };
  }

  function previewTable(table, pk, data, options, warnings) {
    const { columns, rows, target_columns: targets, pk: suggested } = data;
    const skipped = new Set(options.getAll("skip"));
    // Derive this default without saving a skip, so collapsing the object
    // restores the original. An explicit type, destination or key keeps it.
    for (const source of options.getAll("unpack")) {
      if (!Object.hasOwn(data.unpack, source)) continue;
      if (!options.has((targets ? "name." : "type.") + source) && options.get("pk") !== source)
        skipped.add(source);
    }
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
    const controls = columns.map(({ name, type, parent, key, suggestedName = name }) => {
      const th = document.createElement("th");
      th.scope = "col";
      head.append(th);
      const select = document.createElement("select");
      const input = document.createElement("input");
      const mapped = options.get("name." + name);
      if (targets) {
        th.textContent = name;
        select.setAttribute("aria-label", `Destination for ${name}`);
        const target = skipped.has(name) ? null : mapped ?? suggestedName;
        destinationOptions(select, target, destinations, columns.length * targets.length > 20000);
        if (mapped !== null && target !== null && !select.value) {
          warnings.add(`No destination “${mapped}” for “${name}”.`);
        }
      } else {
        if (parent !== undefined) {
          const label = document.createElement("small");
          label.textContent = name;
          th.append(label);
        }
        input.value = mapped ?? suggestedName;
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
      return { source: name, parent, key, input, select };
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

    for (const [i, row] of rows.entries()) {
      const tr = body.insertRow();
      for (const { name, values } of columns) {
        const cell = tr.insertCell();
        const value = values ? values[i] : Object.hasOwn(row, name) ? row[name] : null;
        if (value == null) {
          cell.className = "ifu-null";
          cell.textContent = "NULL";
        } else {
          const text = typeof value === "object" ? JSON.stringify(value) : String(value);
          const sample = document.createElement("span");
          sample.textContent = text.length > 240 ? text.slice(0, 240) + "…" : text;
          cell.append(sample);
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
      for (const { source, parent, key, input, select } of controls) {
        if (!select.value) continue;
        const target = destinations.get(select.value.toLowerCase());
        const name = target ? target.name : input.value.trim();
        if (!name) throw new Error("Each imported column needs a name.");
        if (names.has(name.toLowerCase())) throw new Error(`More than one column maps to “${name}”.`);
        names.add(name.toLowerCase());
        columns.push({ source: parent ?? source, key, name, type: target ? target.type : select.value });
      }
      if (!columns.length) throw new Error("Choose at least one column to import.");
      if (columns.length + (!targets && !pk.value ? 1 : 0) > 2000)
        throw new Error("Skip some columns to fit the 2,000 column limit, including the primary key.");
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
              <p id="ifu-headers-help">Enter one header per line.</p>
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
            <details class="ifu-metadata">
              <summary>Table metadata <span></span></summary>
              <p>Anyone who can read this table can see these details. Clear the source URL to omit the link.</p>
              <div class="ifu-metadata-fields">
                <div class="ifu-pair">
                  <label>Source<input name="source" maxlength="16384" placeholder="Source name"></label>
                  <label>Source URL<input name="source_url" inputmode="url" spellcheck="false" autocapitalize="none" maxlength="16384" placeholder="https://…"></label>
                </div>
                <label>Title<input name="title" maxlength="16384" placeholder="Display name for the table"></label>
                <label>Description<textarea name="description" rows="3" maxlength="16384"></textarea></label>
                <div class="ifu-pair">
                  <label>License<input name="license" maxlength="16384"></label>
                  <label>License URL<input name="license_url" inputmode="url" spellcheck="false" autocapitalize="none" maxlength="16384" placeholder="https://…"></label>
                  <label>About<input name="about" maxlength="16384"></label>
                  <label>About URL<input name="about_url" inputmode="url" spellcheck="false" autocapitalize="none" maxlength="16384" placeholder="https://…"></label>
                </div>
              </div>
            </details>
            <div class="ifu-unpack" hidden>
              <div role="group" aria-label="Unpack JSON"></div>
              <p hidden>Unpacking skips the original column by default. Keep it to preserve keys that appear after the preview.</p>
            </div>
            <p class="ifu-hint"></p>
            <div class="ifu-scroll" tabindex="0" role="region" aria-label="Preview rows">
              <table aria-label="Data preview"></table>
            </div>
          </fieldset>
        </form>
        <div class="ifu-job" hidden>
          <div class="ifu-context" hidden>
            <strong hidden></strong>
            <span></span> <span role="img" aria-label="into table">→</span> <code></code>
          </div>
          <div class="ifu-status">
            <strong role="status"></strong>
            <span class="ifu-percent" aria-hidden="true" hidden></span>
          </div>
          <progress aria-label="Import progress"></progress>
          <a class="ifu-staging" hidden rel="noreferrer">View rows so far</a>
          <p>You can close this dialog. The import will continue in the background.</p>
        </div>
        <p class="ifu-error" hidden role="alert" tabindex="-1"></p>
      </div>
      <div class="modal-footer">
        <button class="modal-btn modal-btn-ghost ifu-back" hidden>Back</button>
        <button class="modal-btn modal-btn-danger ifu-cancel" hidden>Cancel and discard</button>
        <button class="modal-btn ifu-keep" hidden>Stop and keep rows</button>
        <button class="modal-btn modal-btn-ghost ifu-close">Cancel</button>
        <button class="modal-btn modal-btn-primary" type="submit" form="ifu-form">Preview rows</button>
        <a class="modal-btn modal-btn-primary ifu-result" hidden>View table</a>
      </div>`;

    const find = (selector) => dialog.querySelector(selector);
    const form = find("form");
    const source = find(".ifu-source");
    const preview = find(".ifu-preview");
    const url = find(".ifu-source input[type=url]");
    const metadata = find(".ifu-metadata");
    const metadataInputs = [...metadata.querySelectorAll("[name]")];
    const edits = new Map();
    const format = find(".ifu-format");
    const key = find(".ifu-key");
    const name = find(".ifu-name");
    const upsert = find(".ifu-upsert");
    const submit = find("[type=submit]");
    const back = find(".ifu-back");
    const close = find(".ifu-close");
    const cancel = find(".ifu-cancel");
    const keep = find(".ifu-keep");
    const staging = find(".ifu-staging");
    const error = find(".ifu-error");
    const job = find(".ifu-job");
    const context = find(".ifu-context");
    const progress = find("progress");
    const percent = find(".ifu-percent");
    const controller = new AbortController();
    let timer, original, token, readColumns, readMetadata;
    find(".modal-meta").textContent = table === null ? database : `${database}.${table}`;
    url.value = options.get("url") || "";
    // Keep URLs supplied by prefilled links. Never put a pasted URL in history.
    url.oninput = () => {
      const previous = options.get("url") || original?.url;
      if (!previous || url.value === previous) return;
      options.delete("url");
      options.delete("expected_rows");
      // A different download shouldn't inherit the old dataset's attribution.
      for (const key of metadataKeys) options.delete("metadata." + key);
      edits.clear();
    };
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

    function displayMetadata(data) {
      const current = data.metadata;
      metadata.hidden = current === null;
      if (metadata.hidden) return () => ({});
      const sourceField = find('[name="source_url"]');
      const summary = metadata.querySelector("summary span");
      function updateSummary() {
        summary.textContent = sourceField.value.trim() || "No source link";
      }
      for (const input of metadataInputs) {
        const key = input.name;
        // A link can suggest missing fields, never replace an existing
        // attribution. Keep the prior source label and URL together.
        const hasValue = key === "source" || key === "source_url"
          ? current.source || current.source_url : current[key];
        const fallback = key === "source_url" ? data.default_source_url : "";
        const initial = hasValue ? current[key] || "" : options.get("metadata." + key) ?? fallback;
        input.value = edits.get(key) ?? initial;
        input.oninput = () => {
          edits.set(key, input.value);
          // Never copy implicit defaults or existing metadata into history.
          if (table === null && options.has("url")) options.set("metadata." + key, input.value);
          else options.delete("metadata." + key);
          updateSummary();
        };
      }
      updateSummary();
      return () => {
        const changes = {};
        for (const input of metadataInputs) {
          const key = input.name;
          if (current[key] && !edits.has(key)) continue;
          const original = table === null && key === "source_url" ? data.default_source_url : current[key] || "";
          if (input.value.trim() !== original) changes[key] = input.value.trim();
        }
        return changes;
      };
    }

    function display(data) {
      token = data.token;
      readMetadata = displayMetadata(data);
      const warnings = new Set();
      name.value = options.get("table_name") ?? data.table_name;
      find(".ifu-preview .ifu-pair").hidden = name.disabled = table !== null;
      const count = data.rows.length;
      const parts = [
        data.format.toUpperCase(),
        `${data.limited ? "First " : ""}${count} ${count === 1 ? "row" : "rows"}`,
      ];
      if (data.size) parts.push(data.size + " total");
      if (data.json_key != null) {
        parts.push(`Array “${data.json_key}”`);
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
          hint.textContent += " New top-level keys will add columns.";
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
      showPreview(true);
      const groups = unpackGroups(data);
      const expanded = new Set(options.getAll("unpack"));
      for (const source of expanded) {
        if (!groups.has(source)) warnings.add(`Cannot unpack “${source}” as JSON.`);
      }
      const section = find(".ifu-unpack");
      const choices = section.querySelector('[role="group"]');
      section.hidden = !groups.size;
      const title = document.createElement("strong");
      title.textContent = "Unpack JSON";
      choices.replaceChildren(title);
      for (const [source, fields] of groups) {
        const label = document.createElement("label");
        const box = document.createElement("input");
        box.type = "checkbox";
        box.checked = expanded.has(source);
        box.setAttribute("aria-label", `Unpack JSON from ${source}`);
        const count = document.createElement("small");
        count.textContent = `${fields.length} ${fields.length === 1 ? "key" : "keys"}`;
        label.append(box, source, count);
        choices.append(label);
        box.onchange = () => {
          if (box.checked) {
            expanded.add(source);
            options.append("unpack", source);
          } else {
            expanded.delete(source);
            options.delete("unpack", source);
            for (const { name } of fields) {
              options.delete("name." + name);
              options.delete("type." + name);
              options.delete("skip", name);
              if (options.get("pk") === name) options.delete("pk");
            }
          }
          refresh(box.checked ? source : null);
        };
      }
      function refresh(focus) {
        const view = expandedPreview(data, groups, expanded);
        section.querySelector("p").hidden = !expanded.size;
        const issues = new Set(warnings);
        const grid = find("table");
        readColumns = previewTable(grid, find(".ifu-pk"), view, options, issues);
        error.hidden = true;
        if (issues.size) showError([...issues].join(" ") + " Review the import settings.");
        const index = view.columns.findIndex((c) => c.parent === focus);
        const scroll = find(".ifu-scroll");
        if (index >= 0) {
          // Show the original column's skip control alongside its first key
          // when both fit. On narrow screens prefer the extracted fields.
          const cells = grid.rows[0].cells;
          const first = cells[index].getBoundingClientRect();
          const original = cells[index - 1].getBoundingClientRect();
          const start = first.right - original.left <= scroll.clientWidth ? original : first;
          scroll.scrollLeft = start.left - grid.getBoundingClientRect().left;
        } else {
          scroll.scrollLeft = 0;
        }
      }
      refresh(expanded.values().next().value ?? null);
    }

    function tableLink(link, path) {
      const target = path && new URL(path, location.href);
      link.hidden = !target || target.origin !== location.origin;
      if (!link.hidden) link.href = target.href;
      else link.removeAttribute("href");
    }

    function finishJob(canRetry) {
      progress.hidden = percent.hidden = find(".ifu-job p").hidden = true;
      back.hidden = !canRetry;
      if (!canRetry) {
        original = readMetadata = readColumns = token = null;
        form.reset();
      }
    }

    let pollVersion = 0;
    async function poll(statusUrl, retries = 0) {
      const version = pollVersion;
      const status = find("[role=status]");
      try {
        const data = await request(statusUrl, controller.signal);
        if (version !== pollVersion) return;
        if (context.hidden) {
          const host = new URL(data.source_origin).host;
          context.querySelector("span").textContent = data.format.toUpperCase() + " from " + host;
          // Let long table names wrap at underscores without changing copied text.
          const destination = context.querySelector("code");
          destination.replaceChildren();
          for (const part of data.table_name.split(/(?<=_)/)) {
            if (destination.firstChild) destination.append(document.createElement("wbr"));
            destination.append(part);
          }
          context.hidden = false;
        }
        const { row_count: count } = data;
        const rows = `${count.toLocaleString()} ${count === 1 ? "row" : "rows"}`;
        const published = ["completed", "stopped"].includes(data.status);
        const done = published || ["failed", "cancelled"].includes(data.status);
        // Prefer the full response's byte length. Neither a completed
        // download nor an estimated row count implies the import is done.
        const total = data.content_length || Number(options.get("expected_rows"));
        const loaded = data.content_length ? data.bytes_read : count;
        const measuring = total > 0 && data.status === "running";
        percent.hidden = !measuring || loaded > total;
        let loading = count ? `Loaded ${rows} so far…` : "Downloading…";
        if (measuring) {
          progress.max = total;
          progress.value = Math.min(loaded, total);
          percent.textContent = Math.floor(progress.value / total * 100) + "%";
          loading = data.content_length
            ? `Loaded ${rows} · ${data.downloaded} of ${data.size}`
            : `Loaded ${rows} (${total.toLocaleString()} expected)…`;
        } else {
          progress.removeAttribute("value");
        }
        status.textContent = {
          pending: "Waiting to start…",
          running: loading,
          writing: table === null ? "Publishing table…" : `Merging ${rows}…`,
          cancelling: "Cancelling import…",
          stopping: "Stopping import and keeping rows…",
          stopped: `Kept ${rows}.`,
          completed: `Imported ${rows}.`,
          failed: "Import failed.",
          cancelled: "Import cancelled.",
        }[data.status];
        cancel.hidden = !["pending", "running"].includes(data.status);
        keep.hidden = data.status !== "running" || !count;
        tableLink(staging, data.staging_url);
        if (done) {
          error.hidden = true;
          finishJob(data.status === "failed");
          if (data.error) showError(data.error);
          if (published) tableLink(find(".ifu-result"), data.table_url);
          return;
        }
      } catch (e) {
        if (controller.signal.aborted || version !== pollVersion) return;
        if (retries === 3) {
          status.textContent = "Could not check progress. The import may still be running.";
          finishJob(false);
          showError(e.message);
          return;
        }
        status.textContent = "Could not check progress. Retrying…";
        timer = setTimeout(poll, 2000, statusUrl, retries + 1);
        return;
      }
      if (!controller.signal.aborted) timer = setTimeout(poll, 1000, statusUrl);
    }

    function showJob(statusUrl) {
      // Keep the edited preview offscreen in case the job fails.
      form.remove();
      dialog.classList.remove("ifu-wide");
      back.hidden = submit.hidden = true;
      close.textContent = "Close";
      job.hidden = progress.hidden = find(".ifu-job p").hidden = false;
      progress.removeAttribute("value");
      // Use labels supplied for this import, not an existing table’s attribution.
      const label = (key) => (edits.get(key) ?? options.get("metadata." + key) ?? "").trim();
      const title = context.querySelector("strong");
      title.textContent = label("title") || label("source");
      title.hidden = !title.textContent;
      context.hidden = true;
      find("[role=status]").textContent = "Waiting to start…";
      // Back from the staging table should resume polling. Store only the
      // job ID on this history entry, never the request or its headers.
      staging.onclick = () => {
        history.replaceState({ ...history.state, importFromUrlJob: statusUrl.split("/").pop() }, "");
      };
      async function stop(action) {
        // Ignore a status response that was already in flight when we stopped.
        clearTimeout(timer);
        pollVersion++;
        modal.busy = close.disabled = staging.inert = true;
        cancel.disabled = keep.disabled = true;
        error.hidden = true;
        try {
          await request(statusUrl + "/" + action, controller.signal, {});
          cancel.hidden = keep.hidden = staging.hidden = true;
        } catch (e) {
          if (!controller.signal.aborted) showError(e.message);
        } finally {
          modal.busy = close.disabled = staging.inert = false;
          cancel.disabled = keep.disabled = false;
        }
        if (controller.signal.aborted) return;
        if (error.hidden) close.focus();
        poll(statusUrl);
      }
      cancel.onclick = () => stop("cancel");
      keep.onclick = () => stop("stop");
      poll(statusUrl);
    }

    form.onsubmit = async (event) => {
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
            headers: readHeaders(find(".ifu-source textarea").value),
            format: format.value,
            json_key: key.parentElement.hidden ? null : key.value || null,
          };
          display(await request(base + "/preview", controller.signal, original));
        } else {
          const data = await request(base + "/start", controller.signal, {
            ...original,
            token,
            table_name: table ?? name.value.trim(),
            metadata: readMetadata(),
            ...readColumns(upsert.checked),
          });
          showJob(data.status_url);
        }
      } catch (e) {
        active.disabled = false;
        if (starting && e.message.includes("metadata")) metadata.open = true;
        submit.textContent = label;
        showError(e.message);
      } finally {
        modal.busy = close.disabled = submit.disabled = back.disabled = false;
        if (!job.hidden) close.focus();
      }
    };
    function clearJob(url) {
      const state = history.state;
      if (state?.importFromUrlJob) delete state.importFromUrlJob;
      history.replaceState(state, "", url);
    }
    back.onclick = () => {
      if (job.hidden) return showPreview(false);
      // Do not resume a previous failure if the user retries and reloads.
      if (history.state?.importFromUrlJob) clearJob(location.href);
      job.hidden = true;
      job.before(form);
      submit.hidden = false;
      close.textContent = "Cancel";
      // A fresh page reached via browser Back has no in-memory preview.
      showPreview(!!token);
    };
    // Match Insert's implicit dismissals. An explicit Cancel is intentional,
    // and closing a running job just leaves it working in the background.
    const sourceFields = [...source.querySelectorAll("input, select, textarea")];
    const initialValues = sourceFields.map((field) => field.value);
    modal.beforeClose = (reason) => {
      if (reason === "cancel" || (!job.hidden && back.hidden)) return true;
      if (!token && sourceFields.every((field, i) => field.value === initialValues[i])) return true;
      return DatasetteModal.confirm({
        message: "Discard this import setup?",
        confirmLabel: "Discard",
        cancelLabel: "Keep editing",
        danger: true,
      });
    };
    close.onclick = () => modal.requestClose();
    document.body.append(modal);
    bindLink(form, options, controller.signal);
    dialog.addEventListener("close", () => {
      controller.abort();
      clearTimeout(timer);
      modal.remove();
      if (activeModal !== modal) return;
      activeModal = null;
      if (route.test(location.hash)) {
        clearJob(location.pathname + location.search);
      }
    });
    const jobId = history.state?.importFromUrlJob;
    if (/^[0-9a-f]{32}$/.test(jobId)) showJob(base + "/jobs/" + jobId);
    modal.show({ returnFocusTo: button, initialFocus: job.hidden ? url : close });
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
