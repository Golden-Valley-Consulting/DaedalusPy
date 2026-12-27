// Monitor de dados do DaedalusPy. Todo texto entra por textContent: nada do projeto vira HTML. Nada sai desta página.
(function () {
  "use strict";
  var DATA = window.DAEDALUSPY_MONITOR || null;
  var POLL = 15000;
  var version = null, lost = false, waiting = false;
  var filters = {};
  var main = document.getElementById("conteudo");
  var tip = document.getElementById("tip");
  var SVG = "http://www.w3.org/2000/svg";

  // --- montagem --------------------------------------------------------------------------------
  function put(node, children) {
    children.forEach(function (child) {
      if (Array.isArray(child)) { put(node, child); }
      else if (child !== null && child !== undefined && child !== false) {
        node.appendChild(child.nodeType ? child : document.createTextNode(String(child)));
      }
    });
    return node;
  }
  function set(node, attrs) {
    Object.keys(attrs || {}).forEach(function (key) {
      var value = attrs[key];
      if (value === null || value === undefined || value === false) { return; }
      if (key === "on") { Object.keys(value).forEach(function (name) { node.addEventListener(name, value[name]); }); }
      else if (key === "width%") { node.style.width = value + "%"; }
      else { node.setAttribute(key, value === true ? "" : value); }
    });
    return node;
  }
  function h(tag, attrs) { return put(set(document.createElement(tag), attrs), [].slice.call(arguments, 2)); }
  function s(tag, attrs) { return put(set(document.createElementNS(SVG, tag), attrs), [].slice.call(arguments, 2)); }

  // --- texto -----------------------------------------------------------------------------------
  function many(count, one, other) { return number(count) + " " + (count === 1 ? one : other || one + "s"); }
  function number(value, digits) {
    return value === null || value === undefined ? "–" : Number(value).toLocaleString("pt-BR", { maximumFractionDigits: digits || 0 });
  }
  function day(value) {
    var parts = /^(\d{4})-(\d{2})-(\d{2})/.exec(value || "");
    return parts ? parts[3] + "/" + parts[2] + "/" + parts[1] : value || "–";
  }
  function moment(value) {
    var date = value ? new Date(value) : null;
    return !date || isNaN(date) ? "–" : date.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" });
  }
  function hours(value) {
    if (value === null || value === undefined) { return "–"; }
    if (value < 1) { return many(Math.max(0, Math.round(value * 60)), "minuto"); }
    return value < 48 ? many(Math.round(value), "hora") : many(Math.floor(value / 24), "dia");
  }
  function ago(value) { 
    if (!value) { return "nunca"; }
    var age = (Date.now() - new Date(value)) / 36e5;
    return age < 1 / 60 ? "agora" : "há " + hours(age);
  }
  function seconds(value) { return value === null || value === undefined ? "–" : number(value, 1) + " s"; }
  function fold(text) { return String(text || "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase(); }

  // --- peças -----------------------------------------------------------------------------------
  var ICONS = {
    good: ["M3.5 8.5l3 3 6-7"], bad: ["M4 4l8 8M12 4l-8 8"], warn: ["M8 3v6M8 12.4v.1"], none: ["M4 8h8"]
  };
  function icon(kind) {
    return s("svg", { viewBox: "0 0 16 16", width: 16, height: 16, "aria-hidden": "true" },
      s("path", { d: ICONS[kind][0], fill: "none", stroke: "currentColor", "stroke-width": 2, "stroke-linecap": "round", "stroke-linejoin": "round" }));
  }
  function state(kind, text) { return h("span", { "class": "state s-" + kind }, icon(kind), text); }
  function tag(text) { return h("span", { "class": "tag" }, text); }
  function entityLink(id) { return known(id) ? h("a", { href: "#/dado/" + encodeURIComponent(id) }, id) : h("span", null, id || "–"); }
  function pipelineLink(id) { return h("a", { href: "#/pipeline/" + encodeURIComponent(id) }, id); }
  function nodeLink(id) { return DATA.pipelines.some(function (p) { return p.id === id; }) ? pipelineLink(id) : entityLink(id); }
  function known(id) { return DATA.entities.some(function (e) { return e.id === id; }); }
  function list(items, make) {
    if (!items.length) { return "nenhum"; }
    return items.map(function (item, i) { return [i ? ", " : "", make ? make(item) : item]; });
  }
  function head(title, text, back) {
    return h("header", { "class": "head" }, back && h("a", { "class": "back", href: back[0] }, "← " + back[1]), h("h1", null, title), text && h("p", { "class": "soft" }, text));
  }
  function block(title, text) {
    return h("section", { "class": "block" }, h("h2", null, title), text && h("p", { "class": "soft" }, text), [].slice.call(arguments, 2));
  }
  function table(columns, rows, empty) {
    if (!rows.length) { return h("div", { "class": "panel empty" }, empty); }
    return h("div", { "class": "panel scroll" }, h("table", null,
      h("thead", null, h("tr", null, columns.map(function (c) { return h("th", { scope: "col", "class": c[1] }, c[0]); }))),
      h("tbody", null, rows.map(function (row) {
        return h("tr", null, row.map(function (cell, i) {
          return h(i ? "td" : "th", { "class": columns[i][1], scope: i ? null : "row" }, cell);
        }));
      }))));
  }
  function facts(rows) {
    return h("dl", { "class": "facts" }, rows.filter(Boolean).map(function (row) { return [h("dt", null, row[0]), h("dd", null, row[1] || "–")]; }));
  }
  function copy(text) {
    if (!navigator.clipboard) { return null; }
    var button = h("button", { type: "button", "class": "quiet", "aria-label": "Copiar o comando " + text }, "Copiar");
    button.addEventListener("click", function () {
      navigator.clipboard.writeText(text).then(function () {
        button.textContent = "Copiado";
        setTimeout(function () { button.textContent = "Copiar"; }, 1500);
      }, function () { button.textContent = "Não copiou"; });
    });
    return button;
  }
  function action(text) {
    if (!text) { return null; }
    return h("div", { "class": "fix" }, /^daedaluspy /.test(text) ? [h("code", null, text), copy(text)] : h("span", null, "Próximo passo: " + text));
  }
  function meter(value) {
    return h("div", { "class": "bar" + (value === null || value === undefined ? " off" : "") }, value !== null && value !== undefined && h("i", { "width%": value }));
  }
  function hint(node, text) {
    function show(event) {
      tip.textContent = text;
      tip.hidden = false;
      var box = node.getBoundingClientRect();
      var x = event.type === "focus" ? box.left : event.clientX, y = event.type === "focus" ? box.bottom : event.clientY;
      tip.style.left = Math.max(8, Math.min(x + 12, window.innerWidth - tip.offsetWidth - 8)) + "px";
      tip.style.top = (y + 16 + tip.offsetHeight > window.innerHeight ? y - tip.offsetHeight - 10 : y + 16) + "px";
    }
    function hide() { tip.hidden = true; }
    ["mousemove", "focus"].forEach(function (name) { node.addEventListener(name, show); });
    ["mouseleave", "blur"].forEach(function (name) { node.addEventListener(name, hide); });
    return node;
  }

  // --- filtros ---------------------------------------------------------------------------------
  function filtered(view, items, fields, draw) {
    var chosen = filters[view] = filters[view] || {};
    var out = h("div"), count = h("span", { "class": "result", role: "status" });
    function update() {
      var found = items.filter(function (item) {
        return fields.every(function (f) {
          var value = chosen[f.id];
          return !value || (f.options ? f.value(item) === value : fold(f.value(item)).indexOf(fold(value)) >= 0);
        });
      });
      count.textContent = found.length === items.length ? number(items.length) + " no total" : number(found.length) + " de " + number(items.length);
      out.textContent = "";
      put(out, [draw(found)]);
    }
    var controls = fields.map(function (f) {
      var control;
      if (f.options) {
        var seen = {};
        items.forEach(function (item) { if (f.value(item)) { seen[f.value(item)] = true; } });
        if (chosen[f.id] && !seen[chosen[f.id]]) { chosen[f.id] = ""; }
        control = h("select", null, h("option", { value: "" }, f.options), Object.keys(seen).sort().map(function (v) {
          return h("option", { value: v, selected: chosen[f.id] === v }, v);
        }));
      } else {
        control = h("input", { type: "search", value: chosen[f.id] || "", placeholder: f.placeholder });
      }
      control.addEventListener("input", function () { chosen[f.id] = control.value; update(); });
      return h("label", null, f.label, control);
    });
    update();
    return [h("div", { "class": "filters" }, controls, count), out];
  }

  // --- gráficos --------------------------------------------------------------------------------
  function nice(max) {
    var step = Math.pow(10, Math.floor(Math.log10(Math.max(max, 1))));
    var top = [1, 2, 4, 5, 8, 10].map(function (m) { return m * step; }).filter(function (v) { return v >= max; })[0];
    return Math.max(top, 2);
  }
  // Colunas empilhadas: groups = [{label, tip, parts: [n, ...]}], colors = uma cor por parte
  function columns(groups, colors, title) {
    var W = Math.max(320, Math.min(main.clientWidth - 130, 1230)), H = 190, left = 52, bottom = 26, top = 12, plot = H - bottom - top;
    var max = nice(Math.max.apply(null, groups.map(function (g) { return g.parts.reduce(function (a, b) { return a + b; }, 0); })));
    var band = (W - left - 8) / groups.length, width = Math.min(24, band * 0.7), every = Math.ceil(groups.length / 10);
    var svg = s("svg", { "class": "chart", viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": title });
    [0, max / 2, max].forEach(function (value) {
      var y = top + plot * (1 - value / max);
      put(svg, [s("line", { x1: left, x2: W, y1: y, y2: y, stroke: value ? "var(--line)" : "var(--axis)" }), s("text", { x: left - 8, y: y + 4, "text-anchor": "end" }, number(value))]);
    });
    groups.forEach(function (group, i) {
      var x = left + band * i + (band - width) / 2, y = top + plot, last = -1;
      group.parts.forEach(function (n, k) { if (n) { last = k; } });
      var column = s("g", { tabindex: 0, role: "img", "aria-label": group.tip.replace("\n", ": ") }, s("rect", { x: left + band * i, y: top, width: band, height: plot, fill: "transparent" }));
      group.parts.forEach(function (n, k) {
        if (!n) { return; }
        var size = Math.max(plot * n / max, 2), r = k === last ? Math.min(4, size) : 0, height = size - (k === last ? 0 : 2);
        y -= size;
        var base = y + (k === last ? size : size), edge = base - Math.max(height, 1);
        put(column, [s("path", { fill: colors[k], d: "M" + x + " " + base + "V" + (edge + r) + "q0 " + -r + " " + r + " " + -r + "h" + (width - 2 * r) + "q" + r + " 0 " + r + " " + r + "V" + base + "z" })]);
      });
      put(svg, [hint(column, group.tip)]);
      if (i % every === 0) { put(svg, [s("text", { x: left + band * (i + 0.5), y: H - 8, "text-anchor": "middle" }, group.label)]); }
    });
    return svg;
  }

  // --- execuções -------------------------------------------------------------------------------
  function allRuns() {
    return DATA.pipelines.reduce(function (found, p) { return found.concat(p.runs); }, [])
      .sort(function (a, b) { return String(b.started_at).localeCompare(String(a.started_at)); });
  }
  function runState(run) { return run.ok ? state("good", "Concluída") : state("bad", run.status === "failed" ? "Falhou" : run.status || "Sem status"); }
  function written(run) {
    return [number(run.rows), run.files_ok + run.files_failed > 0 && h("div", { "class": "small soft" }, many(run.files_ok, "arquivo ok", "arquivos ok") + ", " + number(run.files_failed) + " com falha")];
  }
  function runDetail(run) {
    var parts = [run.error && h("p", { "class": "detail" }, run.error)];
    if (run.redone) { parts.push(h("p", { "class": "small soft" }, "A data já foi refeita.")); }
    else if (run.command) { parts.push(action(run.command)); }
    if (run.file_errors.length || run.steps.length) {
      parts.push(h("details", null, h("summary", null, "Ver os passos"), h("div", { "class": "steps" },
        run.file_errors.map(function (f) { return h("p", { "class": "small" }, h("code", null, f.file), " ", f.error); }),
        run.steps.length > 0 && h("table", null, h("thead", null, h("tr", null, ["Passo", "Situação", "Entrou", "Saiu", "Tempo"].map(function (t) { return h("th", { scope: "col" }, t); }))),
          h("tbody", null, run.steps.map(function (step) {
            return h("tr", null, h("td", null, step.name, step.error && h("div", { "class": "soft" }, step.error)),
              h("td", null, step.status === "success" ? "ok" : step.status === "failed" ? "falhou" : step.status), h("td", null, number(step.rows_in)), h("td", null, number(step.rows_out)), h("td", null, seconds(step.duration_s)));
          }))))));
    }
    return h("div", { "class": "what" }, parts);
  }
  function runTable(runs, withPipeline) {
    var columnsOf = [["Situação"], withPipeline && ["Pipeline"], ["Data do dado"], ["Início"], ["Duração", "num"], ["Linhas gravadas", "num"], ["Detalhe", "wide"]].filter(Boolean);
    return table(columnsOf, runs.map(function (run) {
      return [runState(run), withPipeline && pipelineLink(run.pipeline), day(run.date), h("span", { "class": "keep" }, moment(run.started_at)), seconds(run.duration_s), written(run), runDetail(run)].filter(function (c) { return c !== false && c !== undefined; });
    }), "Nenhuma execução guardada aqui.");
  }
  function matrix() {
    var dates = {};
    DATA.pipelines.forEach(function (p) { p.runs.forEach(function (r) { if (r.date) { dates[r.date] = true; } }); });
    dates = Object.keys(dates).sort().slice(-14);
    if (!dates.length) { return h("div", { "class": "panel empty" }, "Nenhuma execução guardada. Rode daedaluspy run <pipeline> --date <data>."); }
    return h("div", { "class": "panel scroll" }, h("table", { "class": "matrix" },
      h("thead", null, h("tr", null, h("th", { scope: "col" }, "Pipeline"), dates.map(function (d) { return h("th", { scope: "col" }, day(d).slice(0, 5)); }))),
      h("tbody", null, DATA.pipelines.map(function (p) {
        return h("tr", null, h("th", { scope: "row" }, pipelineLink(p.id)), dates.map(function (d) {
          var open = DATA.open_failures.filter(function (r) { return r.pipeline === p.id && r.date === d; })[0];
          var run = open || p.runs.filter(function (r) { return r.date === d; })[0];
          if (!run) { return h("td", null, h("span", { "class": "cell none", role: "img", "aria-label": "sem execução em " + day(d) }, "·")); }
          var ok = !open, text = p.id + ", " + day(d) + "\n" + (ok ? "Concluída, " + many(run.rows || 0, "linha") : "Falhou" + (run.error ? ": " + run.error.slice(0, 160) : ""));
          return h("td", null, hint(h("a", { "class": "cell " + (ok ? "good" : "bad"), href: "#/pipeline/" + encodeURIComponent(p.id), "aria-label": text }, icon(ok ? "good" : "bad")), text));
        }));
      }))));
  }

  // --- páginas ---------------------------------------------------------------------------------
  var LEVEL = { critical: ["bad", "Crítico"], warning: ["warn", "Atenção"], info: ["none", "Aviso"] };
  function todo(items) {
    if (!items.length) { return h("div", { "class": "panel empty" }, state("good", "Nada pede ação agora.")); }
    return h("ul", { "class": "todo panel" }, items.map(function (item) {
      var level = LEVEL[item.severity], title = item.target
        ? h("a", { href: "#/" + (item.target.kind === "entity" ? "dado" : "pipeline") + "/" + encodeURIComponent(item.target.id) }, item.title) : item.title;
      return h("li", null, h("span", { "class": "mark s-" + level[0], role: "img", "aria-label": level[1] }, icon(level[0])),
        h("div", { "class": "what" }, h("h3", null, title), item.detail && h("p", { "class": "detail", title: item.detail }, item.detail), action(item.action)),
        h("div", { "class": "who" }, h("b", null, item.owner || "definir dono"), item.area + (item.since ? ", " + ago(item.since) : "")));
    }));
  }
  function area(label, href, kind, status, text) {
    return h("a", { href: href }, h("span", { "class": "top" }, label, state(kind, status)), h("span", { "class": "small soft" }, text));
  }
  function proof(id) { return DATA.evidence.filter(function (e) { return e.id === id; })[0]; }
  function areas() {
    var sum = DATA.summary, open = DATA.privacy.incidents.filter(function (i) { return i.state !== "completo"; });
    var overdue = open.filter(function (i) { return i.state !== "em aberto"; }).length;
    var errors = DATA.findings.filter(function (f) { return f.severity === "error"; }).length;
    var runs = DATA.pipelines.some(function (p) { return p.runs.length; });
    var cloud = proof("audit_cloud"), fresh = proof("freshness"), warnings = DATA.findings.length - errors;
    return h("div", { "class": "areas panel" },
      area("Execuções", "#/execucoes", sum.pipelines_failing ? "bad" : runs ? "good" : "none", sum.pipelines_failing ? "Falha aberta" : runs ? "Em dia" : "Sem dado",
        sum.pipelines_failing ? number(sum.pipelines_failing) + " de " + many(sum.pipelines, "pipeline") + " com falha sem refazer" : many(sum.pipelines, "pipeline")),
      area("Qualidade", "#/qualidade", sum.failed_quality ? "bad" : sum.score === null ? "none" : sum.measured < sum.entities ? "warn" : "good",
        sum.score === null ? "Sem medição" : "Nota " + number(sum.score, 1), number(sum.measured) + " de " + many(sum.entities, "entidade") + (sum.measured === 1 ? " medida" : " medidas")),
      area("Atualização", "#/qualidade", sum.fresh_late ? "bad" : fresh.state === "ausente" ? "none" : fresh.state === "velha" ? "warn" : "good",
        sum.fresh_late ? number(sum.fresh_late) + " fora do prazo" : fresh.state === "ausente" ? "Sem medição" : fresh.state === "velha" ? "Medição antiga" : "No prazo",
        many(sum.fresh_ok + sum.fresh_late, "entidade") + " com prazo declarado"),
      area("Privacidade", "#/privacidade", overdue ? "bad" : open.length ? "warn" : "good", overdue ? "Prazo vencido" : open.length ? "Incidente aberto" : "Sem incidente",
        many(sum.personal_entities, "entidade") + " com dado pessoal"),
      area("Conformidade", "#/conformidade", errors ? "bad" : warnings ? "warn" : cloud.state === "ausente" ? "none" : "good",
        errors ? many(errors, "erro") : warnings ? many(warnings, "aviso") : "Sem achados",
        cloud.state === "ausente" ? "A nuvem ainda não foi auditada" : "Nuvem auditada " + ago(cloud.at)));
  }
  function overview() {
    var sum = DATA.summary, all = filters.todo === "all", items = DATA.attention;
    var title = sum.critical ? many(sum.critical, "problema crítico pede ação", "problemas críticos pedem ação") : sum.warning
      ? "Nada crítico, e " + many(sum.warning, "ponto pede atenção", "pontos pedem atenção") : "Está tudo em ordem";
    var shown = all ? items : items.slice(0, 6);
    var listing = h("div", null, todo(shown));
    if (items.length > 6) {
      var more = h("button", { type: "button", "class": "quiet" }, all ? "Mostrar só os principais" : "Mostrar os " + items.length);
      more.addEventListener("click", function () { filters.todo = all ? "" : "all"; render(true); });
      put(listing, [h("p", { "class": "more" }, more)]);
    }
    return [head(title, [DATA.meta.organization, many(sum.entities, "entidade"), many(sum.pipelines, "pipeline"), many(DATA.domains.length, "domínio")].filter(Boolean).join(" · ")),
      h("div", { "class": "split" }, h("section", { "aria-label": "O que pede ação" }, listing), h("section", { "aria-label": "Situação por área" }, areas())),
      block("Execuções por data", "Cada coluna é a data do dado. Uma falha continua marcada até a mesma data ser refeita.", matrix()),
      block("Domínios", null, table([["Domínio"], ["Dono"], ["Entidades", "num"], ["Com dado pessoal", "num"], ["Nota", "num"], ["Reprovadas", "num"], ["Atrasadas", "num"], ["Falhas abertas", "num"], ["Erros de conformidade", "num"]],
        DATA.domains.map(function (d) {
          return [d.domain || "sem domínio", d.owner || state("warn", "definir"), number(d.entities), number(d.personal), number(d.score, 1), number(d.failed_quality), number(d.late), number(d.open_failures), number(d.findings)];
        }), "Nenhum domínio declarado."))];
  }
  function runsPage() {
    var runs = allRuns(), days = {};
    runs.forEach(function (run) {
      var date = new Date(run.started_at), key = isNaN(date) ? null : date.getFullYear() + "-" + ("0" + (date.getMonth() + 1)).slice(-2) + "-" + ("0" + date.getDate()).slice(-2);
      if (key) { days[key] = days[key] || [0, 0]; days[key][run.ok ? 0 : 1] += 1; }
    });
    var keys = Object.keys(days).sort().slice(-30);
    var chart = keys.length > 1 && block("Execuções por dia", null, h("div", { "class": "panel pad" },
      h("div", { "class": "legend" }, ["Concluídas", "Com falha"].map(function (name, i) { var key = h("i"); key.style.background = i ? "var(--bad)" : "var(--good)"; return h("span", null, key, name); })),
      columns(keys.map(function (key) {
        return { label: day(key).slice(0, 5), parts: days[key], tip: day(key) + "\n" + many(days[key][0], "concluída") + ", " + number(days[key][1]) + " com falha" };
      }), ["var(--good)", "var(--bad)"], "Execuções por dia, concluídas e com falha")));
    var failed = DATA.open_failures.length;
    return [head("Execuções", failed ? many(failed, "data falhou e ainda não foi refeita", "datas falharam e ainda não foram refeitas") : "Nenhuma falha em aberto"),
      matrix(), chart,
      block("Histórico", null, filtered("runs", runs, [
        { id: "text", label: "Pipeline", placeholder: "nome do pipeline", value: function (r) { return r.pipeline; } },
        { id: "state", label: "Situação", options: "Todas", value: function (r) { return r.ok ? "Concluída" : "Falhou"; } },
        { id: "date", label: "Data do dado", options: "Todas", value: function (r) { return r.date; } }
      ], function (found) { return [runTable(found.slice(0, 200), true), found.length > 200 && h("p", { "class": "soft small" }, "Mostrando as 200 mais recentes. Filtre para ver as outras.")]; }))];
  }
  var DIMENSIONS = ["completude", "unicidade", "validade", "consistência", "atualidade"];
  function qualityState(e) {
    var q = e.quality;
    if (!q || q.score === null) { return state("none", "Sem medição"); }
    return q.status === "reprovada" ? state("bad", "Reprovada") : q.failing.length ? state("warn", "Com aviso") : state("good", "Aprovada");
  }
  function freshState(e) {
    var f = e.freshness;
    if (!f || f.status === "none") { return state("none", f ? "Sem prazo" : "Sem medição"); }
    if (f.status !== f.measured_status) { return state("warn", "Medir de novo"); }
    return f.status === "ok" ? state("good", "No prazo") : f.status === "warn" ? state("warn", "Perto do limite") : state("bad", "Atrasada");
  }
  function byDomain(e) { return e.domain || "sem domínio"; }
  function qualityPage() {
    var sum = DATA.summary, order = { reprovada: 0, aprovada: 1 };
    var items = DATA.entities.slice().sort(function (a, b) {
      function key(e) { return e.quality && e.quality.score !== null ? order[e.quality.status] * 1000 + e.quality.score : 5000; }
      return key(a) - key(b) || a.id.localeCompare(b.id);
    });
    return [head("Qualidade e atualização", sum.score === null ? "Nenhuma entidade foi medida ainda" : "Nota média " + number(sum.score, 1) + " de 100, com " + number(sum.measured) + " de " + many(sum.entities, "entidade") + (sum.measured === 1 ? " medida" : " medidas")),
      filtered("quality", items, [
        { id: "text", label: "Entidade", placeholder: "nome da entidade", value: function (e) { return e.id; } },
        { id: "domain", label: "Domínio", options: "Todos", value: byDomain }
      ], function (found) {
        return [block("Nota por entidade", "Cada regra vale a parte das linhas que passaram. Regra obrigatória que falha reprova a entidade, com qualquer nota.",
          table([["Entidade"], ["Situação"], ["Nota", "num"]].concat(DIMENSIONS.map(function (d) { return [d.charAt(0).toUpperCase() + d.slice(1)]; }), [["Dado de"]]),
            found.map(function (e) {
              var q = e.quality || { dimensions: {}, failing: [], score: null };
              return [entityLink(e.id), [qualityState(e), q.failing.map(function (f) { return h("div", { "class": "small soft" }, f); })], h("strong", null, number(q.score, 1))].concat(DIMENSIONS.map(function (d) {
                var v = q.dimensions[d];
                return v === null || v === undefined ? h("span", { "class": "soft" }, "sem regra") : [number(v, 1), meter(v)];
              }), [day(q.date_reference)]);
            }), "Nenhuma entidade com este filtro.")),
          block("Atualização dos dados", "Idade da partição mais nova, recalculada agora a partir da última medição (" + ago(proof("freshness").at) + ").",
            table([["Entidade"], ["Situação"], ["Última partição"], ["Gravada"], ["Idade", "num"], ["Aviso depois de", "num"], ["Atrasada depois de", "num"]],
              found.map(function (e) {
                var f = e.freshness || {};
                return [entityLink(e.id), freshState(e), day(f.partition), moment(f.written_at), hours(f.age_hours), hours(f.warn_after_hours), hours(f.error_after_hours)];
              }), "Nenhuma entidade com este filtro."))];
      })];
  }
  var CLASSES = { "public": "pública", internal: "interna", confidential: "confidencial", restricted: "restrita" };
  var TIERS = { raw: "Bruta (raw)", clear: "Tratada (clear)", model: "Modelo (model)" };
  function tier(e) { return TIERS[e.tier] || e.tier || "–"; }
  function catalogPage() {
    return [head("Catálogo", "O que existe, de quem é e como está"),
      filtered("catalog", DATA.entities, [
        { id: "text", label: "Buscar", placeholder: "entidade, coluna, termo ou descrição", value: function (e) {
          return [e.id, e.description, e.owner].concat(e.columns.map(function (c) { return [c.name, c.term, c.description].join(" "); })).join(" ");
        } },
        { id: "domain", label: "Domínio", options: "Todos", value: byDomain },
        { id: "tier", label: "Camada", options: "Todas", value: tier },
        { id: "personal", label: "Dado pessoal", options: "Todos", value: function (e) { return e.personal ? "Com dado pessoal" : "Sem dado pessoal"; } }
      ], function (found) {
        return table([["Entidade"], ["Camada"], ["Domínio"], ["Dono"], ["Colunas", "num"], ["Pessoais", "num"], ["Qualidade"], ["Atualização"], ["Nuvem"]], found.map(function (e) {
          return [[entityLink(e.id), h("div", { "class": "detail soft small" }, e.description)], tier(e), byDomain(e), e.owner || state("warn", "definir"), number(e.columns.length), number(e.personal), qualityState(e), freshState(e), cloudState(e)];
        }), "Nenhuma entidade com este filtro.");
      }),
      DATA.glossary.length > 0 && block("Glossário de negócio", null, filtered("glossary", DATA.glossary, [
        { id: "text", label: "Termo", placeholder: "termo ou definição", value: function (t) { return t.name + " " + t.definition; } }
      ], function (found) {
        return table([["Termo"], ["Definição", "wrap"], ["Dono"], ["Usado em"]], found.map(function (t) {
          return [t.name, t.definition, t.owner_role || "–", list(t.usages, function (u) { return [entityLink(u.entity), u.column ? "." + u.column : ""]; })];
        }), "Nenhum termo com este filtro.");
      }))];
  }
  function cloudState(e) {
    return e.cloud === "conforme" ? state("good", "Conforme") : e.cloud === "não conforme" ? state("bad", "Não conforme") : state("none", e.cloud ? "Não verificada" : "Sem auditoria");
  }
  function findingTable(items, empty) {
    return table([["Gravidade"], ["Código"], ["Achado", "wrap"], ["Onde"], ["Como corrigir", "wrap"], ["Origem"]], items.map(function (f) {
      var where = f.entity ? [entityLink(f.entity), f.column ? "." + f.column : ""] : f.pipeline ? pipelineLink(f.pipeline) : "projeto";
      return [f.severity === "error" ? state("bad", "Erro") : state("warn", "Aviso"), h("code", null, f.code), f.message, [where, f.file && h("div", { "class": "small soft" }, f.file + (f.line ? ":" + f.line : ""))], f.fix || "–", f.source];
    }), empty);
  }
  function rowsChart(points, title) {
    return points.length > 1 && block(title, null, h("div", { "class": "panel pad" }, columns(points.slice(-30).map(function (p) {
      return { label: day(p.date).slice(0, 5), parts: [p.rows || 0], tip: day(p.date) + "\n" + many(p.rows || 0, "linha") };
    }), ["var(--series)"], title)));
  }
  function entityPage(id) {
    var e = DATA.entities.filter(function (item) { return item.id === id; })[0];
    if (!e) { return missing("Esta entidade não está no projeto."); }
    var q = e.quality || { dimensions: {}, failing: [], score: null }, t = e.treatment, storage = e.storage || {};
    var found = DATA.findings.filter(function (f) { return f.entity === e.id; });
    return [head(e.id, e.description, ["#/catalogo", "Catálogo"]),
      h("div", { "class": "tags" }, tag(tier(e)), e.classification && tag("Informação " + (CLASSES[e.classification] || e.classification)), e.personal > 0 && tag(many(e.personal, "coluna pessoal", "colunas pessoais")), storage.provider && tag(storage.provider)),
      h("div", { "class": "two block" },
        h("section", { "class": "panel pad" }, h("h2", null, "Responsáveis e lugar"), h("br"), facts([["Domínio", byDomain(e)], ["Dono", [e.owner || state("warn", "definir"), e.owner_contact && h("div", { "class": "small soft" }, e.owner_contact)]],
          ["Steward", [e.steward, e.steward_contact && h("div", { "class": "small soft" }, e.steward_contact)]], ["Onde fica", h("code", null, [storage.container, e.layout].filter(Boolean).join("/"))], ["Formato", e.format], ["Chave", e.primary_key.join(", ")],
          ["Gravada por", list(e.produced_by, nodeLink)], ["Lida por", list(e.consumed_by, nodeLink)], ["Na nuvem", cloudState(e)], ["Código", h("code", null, e.file)]])),
        h("section", { "class": "panel pad" }, h("h2", null, "Qualidade"), h("br"), facts([["Situação", qualityState(e)], ["Nota", number(q.score, 1)], ["Dado de", day(q.date_reference)], ["Atualização", freshState(e)], ["Idade", hours((e.freshness || {}).age_hours)]]), h("br"),
          h("div", { "class": "meters" }, DIMENSIONS.map(function (d) {
            var v = q.dimensions[d];
            return h("div", { "class": "meter" }, h("span", null, d.charAt(0).toUpperCase() + d.slice(1)), meter(v), h("span", { "class": "num" }, v === null || v === undefined ? "–" : number(v, 1)));
          })), q.failing.length > 0 && [h("br"), h("h3", null, "Regras que falharam"), q.failing.map(function (f) { return h("p", { "class": "small" }, f); })])),
      rowsChart(e.quality_history, "Linhas por data"),
      t && block("Dado pessoal", null, h("div", { "class": "panel pad" }, facts([["Titulares", t.titulares], ["Colunas", t.colunas.join(", ")], ["Sensíveis", t.sensiveis.join(", ") || "nenhuma"], ["Finalidade", t.finalidades.join("; ")], ["Base legal", t.bases.join("; ")],
        ["Compartilhamento", t.compartilhamento.join("; ")], ["Transferência internacional", t.transferencia.join(", ") || "nenhuma"], ["Proteção", t.protecao.join(", ")], ["Guarda", e.retention]]))),
      block("Colunas", null, table([["Coluna"], ["Tipo"], ["Aceita vazio"], ["Descrição", "wrap"], ["Regras", "wrap"], ["Dado pessoal"], ["Referência"]], e.columns.map(function (c) {
        return [h("code", null, c.name), h("code", null, c.dtype), c.nullable ? "sim" : "não", c.description || "–", c.rules.length ? h("code", null, c.rules.join(", ")) : "–", c.personal ? [c.personal, c.mask && h("div", { "class": "small soft" }, "máscara " + c.mask)] : "–", c.references || "–"];
      }), "Nenhuma coluna declarada.")),
      found.length > 0 && block("Achados", null, findingTable(found))];
  }
  function pipelinePage(id) {
    var p = DATA.pipelines.filter(function (item) { return item.id === id; })[0];
    if (!p) { return missing("Este pipeline não está no projeto."); }
    var seen = {}, points = p.runs.filter(function (r) { if (!r.ok || !r.date || seen[r.date]) { return false; } seen[r.date] = true; return true; }).sort(function (a, b) { return a.date.localeCompare(b.date); });
    return [head(p.id, p.description || (p.in_code ? null : "Tem histórico, mas não está mais no código"), ["#/execucoes", "Execuções"]),
      h("div", { "class": "two" },
        h("section", { "class": "panel pad" }, h("h2", null, "Resumo"), h("br"), facts([["Situação", p.open_failures ? state("bad", many(p.open_failures, "data por refazer", "datas por refazer")) : p.runs.length ? state("good", "Em dia") : state("none", "Nunca rodou aqui")],
          ["Dono", p.owner || state("warn", "definir")], ["Domínio", p.domain], ["Lê", list(p.sources, nodeLink)], ["Grava", p.target ? entityLink(p.target) : "–"], ["Motor", p.engine]])),
        h("section", { "class": "panel pad" }, h("h2", null, "Passos"), h("ol", null, p.steps.map(function (step) { return h("li", null, h("strong", null, step.name), step.description && h("div", { "class": "small soft" }, step.description)); })))),
      rowsChart(points, "Linhas gravadas por data"),
      block("Execuções", null, runTable(p.runs, false))];
  }
  function missing(text) { return [head("Não encontrado", text, ["#/", "Visão geral"])]; }

  function lineagePage() {
    var domains = {};
    DATA.nodes.forEach(function (n) { if (n.domain) { domains[n.domain] = true; } });
    var chosen = filters.lineage || "", select = h("select", null, h("option", { value: "" }, "Todos"), Object.keys(domains).sort().map(function (d) { return h("option", { value: d, selected: d === chosen }, d); }));
    select.addEventListener("input", function () { filters.lineage = select.value; render(true); });
    var ids = {};
    DATA.nodes.forEach(function (n) { if (!chosen || n.domain === chosen) { ids[n.id] = true; } });
    DATA.edges.forEach(function (e) { if (chosen && DATA.nodes.some(function (n) { return n.domain === chosen && (n.id === e.source || n.id === e.target); })) { ids[e.source] = ids[e.target] = true; } });
    var nodes = DATA.nodes.filter(function (n) { return ids[n.id]; }), edges = DATA.edges.filter(function (e) { return ids[e.source] && ids[e.target]; });
    return [head("Linhagem", "De onde cada dado vem e para onde vai. A borda vermelha marca um problema crítico."),
      h("div", { "class": "filters" }, h("label", null, "Domínio", select)),
      nodes.length > 200 ? h("div", { "class": "panel empty" }, "São " + nodes.length + " nós. Escolha um domínio para desenhar.") : h("div", { "class": "panel pad flow" }, graph(nodes, edges)),
      block("Ligações", null, table([["De"], ["Para"]], edges.map(function (e) { return [nodeLink(e.source), nodeLink(e.target)]; }), "Nenhuma ligação."))];
  }
  function graph(nodes, edges) {
    var level = {}, rows = {}, place = {}, W = 230, H = 46, GX = 70, GY = 18;
    nodes.forEach(function (n) { level[n.id] = 0; });
    for (var turn = 0, changed = true; changed && turn < nodes.length; turn += 1) {
      changed = false;
      edges.forEach(function (e) { if (level[e.target] < level[e.source] + 1) { level[e.target] = level[e.source] + 1; changed = true; } });
    }
    var layers = [];
    nodes.forEach(function (n) { (layers[level[n.id]] = layers[level[n.id]] || []).push(n); });
    layers = layers.filter(Boolean);
    layers.forEach(function (layer, x) {
      if (x) {
        layer.forEach(function (n) {
          var from = edges.filter(function (e) { return e.target === n.id && rows[e.source] !== undefined; }).map(function (e) { return rows[e.source]; });
          n.weight = from.length ? from.reduce(function (a, b) { return a + b; }, 0) / from.length : 1e6;
        });
        layer.sort(function (a, b) { return a.weight - b.weight; });
      }
      layer.forEach(function (n, y) { rows[n.id] = y; });
    });
    var tallest = Math.max.apply(null, layers.map(function (l) { return l.length; }).concat(1));
    layers.forEach(function (layer, x) {
      var shift = (tallest - layer.length) * (H + GY) / 2;
      layer.forEach(function (n, y) { place[n.id] = [2 + x * (W + GX), 2 + shift + y * (H + GY)]; });
    });
    var bad = {};
    DATA.attention.forEach(function (a) { if (a.severity === "critical" && a.target) { bad[a.target.id] = true; } });
    var width = layers.length * (W + GX) - GX + 4, height = tallest * (H + GY) - GY + 4;
    var svg = s("svg", { width: width, height: height, viewBox: "0 0 " + width + " " + height, role: "group", "aria-label": "Grafo de linhagem" });
    edges.forEach(function (e) {
      var a = place[e.source], b = place[e.target], x1 = a[0] + W, y1 = a[1] + H / 2, x2 = b[0], y2 = b[1] + H / 2, mid = (x1 + x2) / 2;
      put(svg, [s("path", { d: "M" + x1 + " " + y1 + "C" + mid + " " + y1 + " " + mid + " " + y2 + " " + x2 + " " + y2 })]);
    });
    nodes.forEach(function (n) {
      var at = place[n.id], label = n.id.length > 29 ? n.id.slice(0, 28) + "…" : n.id;
      var kind = n.type === "pipeline" ? "Pipeline" : n.type === "service" ? "Serviço" : tier(n) + (n.pii ? ", dado pessoal" : "");
      var href = n.type === "pipeline" ? "#/pipeline/" + encodeURIComponent(n.id) : known(n.id) ? "#/dado/" + encodeURIComponent(n.id) : null;
      put(svg, [hint(s("a", { href: href, "class": n.type + (bad[n.id] ? " bad" : ""), "aria-label": n.id + ", " + kind + (bad[n.id] ? ", problema crítico" : "") },
        s("rect", { x: at[0], y: at[1], width: W, height: H, rx: 9 }), s("text", { x: at[0] + 12, y: at[1] + 20 }, label), s("text", { "class": "sub", x: at[0] + 12, y: at[1] + 36 }, kind)), n.id + "\n" + kind)]);
    });
    return svg;
  }
  function privacyPage() {
    var p = DATA.privacy, treated = DATA.entities.filter(function (e) { return e.treatment; }), r = DATA.retention;
    return [head("Privacidade e guarda", (DATA.meta.laws.length ? "Leis da empresa: " + DATA.meta.laws.join(", ") : "Nenhuma lei declarada em governance/organization.py") + ". Rascunho técnico: a validação é do encarregado."),
      block("Incidentes", null, table([["Incidente"], ["Situação"], ["Ciência"], ["Entidades"], ["Comunicações"], ["Falta preencher", "num"]], p.incidents.map(function (i) {
        var kind = i.state === "completo" ? "good" : i.state === "em aberto" ? "warn" : "bad";
        return [i.id, state(kind, i.state.charAt(0).toUpperCase() + i.state.slice(1)), moment(i.discovered_at), i.error || list(i.entities || [], entityLink),
          i.deadlines.length ? i.deadlines.map(function (d) { return h("div", null, d.lei + ", " + d.para + ": " + (d.feito ? "feita" : d.ate ? "até " + moment(d.ate) : "confira o prazo na lei")); }) : "–", number(i.missing.length)];
      }), "Nenhum incidente registrado.")),
      block("Relatórios de impacto (RIPD)", null, table([["Relatório"], ["Situação"], ["Pontos de atenção no código", "wrap"], ["Falta preencher", "num"]], p.ripd.map(function (i) {
        return [i.id, state(i.state === "completo" ? "good" : i.state === "ilegível" ? "bad" : "warn", i.state.charAt(0).toUpperCase() + i.state.slice(1)), i.error || (i.attention || []).join("; ") || "nenhum", number(i.missing.length)];
      }), "Nenhum relatório. Rode daedaluspy privacy ripd.")),
      block("Eliminações a pedido do titular", null, table([["Protocolo"], ["Situação"], ["Quando"], ["Entidades"], ["Linhas tratadas", "num"]], p.erasures.map(function (i) {
        return [i.request || "–", i.ok ? state("good", "Concluída") : state("bad", i.status || "Não terminou"), moment(i.at), list(i.entities, function (name) { return name; }), number(i.rows)];
      }), "Nenhuma eliminação feita daqui.")),
      block("O que é tratado", null, table([["Entidade"], ["Titulares"], ["Colunas pessoais", "wrap"], ["Finalidade", "wrap"], ["Base legal", "wrap"], ["Compartilhamento"], ["Guarda", "wrap"]], treated.map(function (e) {
        var t = e.treatment;
        return [entityLink(e.id), t.titulares, [t.colunas.join(", "), t.sensiveis.length > 0 && h("div", null, state("warn", "Sensível: " + t.sensiveis.join(", ")))], t.finalidades.join("; "), t.bases.join("; ") || state("warn", "sem base legal"), t.compartilhamento.join("; "), e.retention || state("warn", "sem prazo")];
      }), "Nenhuma coluna pessoal declarada.")),
      block("Plano de guarda", r.date ? "Calculado para " + day(r.date) + (r.applied ? ", já executado." : ". É só o plano: nada foi apagado.") : null, table([["Entidade"], ["Regra", "wrap"], ["Corte"], ["Partições vencidas", "num"], ["Linhas vencidas", "num"], ["Guarda legal"]], r.plans.map(function (i) {
        return [entityLink(i.entity), i.rule, day(i.cutoff), number(i.partitions), number(i.rows), i.legal_hold || "não"];
      }), "Sem plano. Rode daedaluspy retention --date <data>."))];
  }
  function compliancePage() {
    var errors = DATA.findings.filter(function (f) { return f.severity === "error"; }).length;
    return [head("Conformidade", many(errors, "erro") + " e " + many(DATA.findings.length - errors, "aviso") + ", somando o código, a nuvem e o lake"),
      filtered("findings", DATA.findings.slice().sort(function (a, b) { return (a.severity !== "error") - (b.severity !== "error") || a.code.localeCompare(b.code); }), [
        { id: "text", label: "Buscar", placeholder: "código, entidade ou texto", value: function (f) { return [f.code, f.entity, f.pipeline, f.message].join(" "); } },
        { id: "source", label: "Origem", options: "Todas", value: function (f) { return f.source; } },
        { id: "severity", label: "Gravidade", options: "Todas", value: function (f) { return f.severity === "error" ? "Erro" : "Aviso"; } }
      ], function (found) { return findingTable(found, "Nenhum achado."); }),
      block("A nuvem contra o código", "Veredito do último daedaluspy audit cloud (" + ago(proof("audit_cloud").at) + ").", table([["Entidade"], ["Veredito"], ["Domínio"]], DATA.entities.map(function (e) { return [entityLink(e.id), cloudState(e), byDomain(e)]; }), "Nenhuma entidade.")),
      block("Medições", "O monitor mostra o que estes comandos mediram por último. Agende-os para a tela refletir o dia.", table([["Medição"], ["Situação"], ["Última"], ["Vale por"], ["Comando"]], DATA.evidence.map(function (e) {
        return [e.title, e.state === "em dia" ? state("good", "Em dia") : e.state === "velha" ? state("warn", "Antiga") : state("none", "Nunca medido"), e.at ? moment(e.at) : "–", many(e.max_age_days, "dia"), action(e.command)];
      }), ""))];
  }

  // --- navegação -------------------------------------------------------------------------------
  var VIEWS = [["", "Visão geral", overview], ["execucoes", "Execuções", runsPage], ["qualidade", "Qualidade", qualityPage], ["catalogo", "Catálogo", catalogPage],
    ["linhagem", "Linhagem", lineagePage], ["privacidade", "Privacidade", privacyPage], ["conformidade", "Conformidade", compliancePage]];
  var AREAS = { "Execuções": "execucoes", "Qualidade": "qualidade", "Atualização": "qualidade", "Privacidade": "privacidade", "Guarda": "privacidade", "Código": "conformidade", "Nuvem": "conformidade", "Lake": "conformidade", "Medições": "conformidade", "Responsáveis": "catalogo" };
  var PARENT = { dado: "catalogo", pipeline: "execucoes" };

  function decode(text) { try { return decodeURIComponent(text); } catch (error) { return text; } }
  function render(keep) {
    var parts = location.hash.replace(/^#\/?/, "").split("/"), name = parts[0], id = decode(parts.slice(1).join("/"));
    if (name === "conteudo") { main.focus(); return; }
    var scroll = window.scrollY, view = VIEWS.filter(function (v) { return v[0] === name; })[0];
    var page = name === "dado" ? entityPage(id) : name === "pipeline" ? pipelinePage(id) : view ? view[2]() : missing("Esta página não existe.");
    tip.hidden = true;
    main.textContent = "";
    if (DATA.meta.code_error) { put(main, [h("div", { "class": "notice", role: "alert" }, h("strong", null, "O código do projeto não carregou. "), "A tela mostra a última versão boa. ", DATA.meta.code_error)]); }
    put(main, page);
    var counts = {};
    DATA.attention.forEach(function (item) { if (item.severity === "critical") { counts[AREAS[item.area]] = (counts[AREAS[item.area]] || 0) + 1; } });
    var nav = document.getElementById("nav");
    nav.textContent = "";
    put(nav, VIEWS.map(function (v) {
      return h("a", { href: "#/" + v[0], "aria-current": (PARENT[name] || name) === v[0] ? "page" : null }, v[1], counts[v[0]] > 0 && h("span", { "class": "count", "aria-label": many(counts[v[0]], "crítico") }, counts[v[0]]));
    }));
    document.getElementById("project").textContent = DATA.meta.project;
    document.title = (DATA.summary.critical ? "(" + DATA.summary.critical + ") " : "") + main.querySelector("h1").textContent + " · " + DATA.meta.project;
    window.scrollTo(0, keep ? scroll : 0);
    clock();
  }
  function clock() {
    var text = !DATA.meta.live ? "Retrato de " + moment(DATA.meta.generated_at) : lost ? "Sem conexão com o monitor. Dados de " + moment(DATA.meta.generated_at) : "Ao vivo, conferido às " + new Date().toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" });
    var live = document.getElementById("live");
    if (live.textContent !== text) { live.textContent = text; }
  }
  // Quem está digitando não perde o campo: a tela nova espera a pessoa sair dele.
  function busy() { var at = document.activeElement; return at && main.contains(at) && /^(INPUT|SELECT)$/.test(at.tagName); }
  function refresh() { if (busy()) { waiting = true; } else { waiting = false; render(true); } }
  function poll() {
    fetch("data.json", { cache: "no-store" }).then(function (response) {
      if (!response.ok) { throw new Error(response.status); }
      return response.json();
    }).then(function (body) {
      lost = false;
      DATA.meta.generated_at = body.data.meta.generated_at;
      if (body.version !== version) { version = body.version; DATA = body.data; refresh(); }
    }).catch(function () { lost = true; }).then(function () { clock(); setTimeout(poll, POLL); });
  }
  function theme() {
    var select = document.getElementById("theme"), saved = "";
    try { saved = localStorage.getItem("daedaluspy-tema") || ""; } catch (error) { saved = ""; }
    function apply() { if (select.value) { document.documentElement.setAttribute("data-theme", select.value); } else { document.documentElement.removeAttribute("data-theme"); } }
    select.value = saved;
    apply();
    select.addEventListener("change", function () { apply(); try { localStorage.setItem("daedaluspy-tema", select.value); } catch (error) { /* navegador sem armazenamento: vale só agora */ } });
  }

  theme();
  if (!DATA) { main.textContent = "Os dados não carregaram. Rode daedaluspy monitor de novo."; return; }
  window.addEventListener("hashchange", function () { render(false); });
  main.addEventListener("focusout", function () { setTimeout(function () { if (waiting && !busy()) { refresh(); } }, 0); });
  render(false);
  if (DATA.meta.live) { version = window.DAEDALUSPY_MONITOR_VERSION; setTimeout(poll, POLL); }
})();
