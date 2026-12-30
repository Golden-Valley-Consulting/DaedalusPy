// Monitor de dados do DaedalusPy. Todo texto entra por textContent: nada do projeto vira HTML. Nada sai desta página.
// Cada tela é painel(...) de gráficos e, embaixo, abaixo(...) com a lista. Clicar num gráfico guarda a escolha em
// picks[tela] e a lista mostra só o que foi escolhido.
(function () {
  "use strict";
  var PAGE = window.DAEDALUSPY_MONITOR || {};  // ambiente: retrato
  var DATA = null;  // o retrato do ambiente escolhido
  var POLL = 15000;
  var version = null, lost = false, waiting = false, collector = null, token = "";
  var origin = null, asked = false, draft = null, trial = null;  // a fonte dos dados: a atual, o que se digita no cadastro e a resposta do teste
  var filters = {}, opened = {}, picks = {}, scope = { env: "", domain: "", cloud: "", days: 14 };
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
  function seconds(value) { return value === null || value === undefined ? "–" : value < 0.1 ? "< 0,1 s" : number(value, 1) + " s"; }
  function fold(text) { return String(text || "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase(); }

  function capital(text) { return text.charAt(0).toUpperCase() + text.slice(1); }
  function percent(part, whole) { return whole ? Math.round(100 * part / whole) + "%" : "–"; }
  function unique(items) { var seen = {}; return items.filter(function (i) { if (!i || seen[i]) { return false; } seen[i] = true; return true; }); }
  function sum(items, value) { return items.reduce(function (total, item) { return total + value(item); }, 0); }

  // --- peças -----------------------------------------------------------------------------------
  // Símbolos do conjunto da marca: Lucide 0.460, traço 1,5. A licença deles:
  /*
   ISC License

   Copyright (c) for portions of Lucide are held by Cole Bemis 2013-2022 as part of Feather (MIT). All other copyright (c) for Lucide are held by Lucide Contributors 2022.

   Permission to use, copy, modify, and/or distribute this software for any
   purpose with or without fee is hereby granted, provided that the above
   copyright notice and this permission notice appear in all copies.

   THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
   WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
   MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
   ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
   WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
   ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
   OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
  */
  var LUCIDE = {
    target: [["circle", { cx: 12, cy: 12, r: 10 }], ["circle", { cx: 12, cy: 12, r: 6 }], ["circle", { cx: 12, cy: 12, r: 2 }]],
    layers: [["path", { d: "m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z" }], ["path", { d: "m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65" }], ["path", { d: "m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65" }]],
    compass: [["path", { d: "m16.24 7.76-1.804 5.411a2 2 0 0 1-1.265 1.265L7.76 16.24l1.804-5.411a2 2 0 0 1 1.265-1.265z" }], ["circle", { cx: 12, cy: 12, r: 10 }]],
    workflow: [["rect", { width: 8, height: 8, x: 3, y: 3, rx: 2 }], ["path", { d: "M7 11v4a2 2 0 0 0 2 2h4" }], ["rect", { width: 8, height: 8, x: 13, y: 13, rx: 2 }]],
    gauge: [["path", { d: "m12 14 4-4" }], ["path", { d: "M3.34 19a10 10 0 1 1 17.32 0" }]],
    database: [["ellipse", { cx: 12, cy: 5, rx: 9, ry: 3 }], ["path", { d: "M3 5V19A9 3 0 0 0 21 19V5" }], ["path", { d: "M3 12A9 3 0 0 0 21 12" }]],
    branch: [["path", { d: "M6 3v12" }], ["circle", { cx: 18, cy: 6, r: 3 }], ["circle", { cx: 6, cy: 18, r: 3 }], ["path", { d: "M18 9a9 9 0 0 1-9 9" }]],
    user: [["path", { d: "M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2" }], ["circle", { cx: 9, cy: 7, r: 4 }], ["path", { d: "m16 11 2 2 4-4" }]],
    shield: [["path", { d: "M20 13c0 5-3.5 7.5-7.66 8.95a1 1 0 0 1-.67-.01C7.5 20.5 4 18 4 13V6a1 1 0 0 1 1-1c2 0 4.5-1.2 6.24-2.72a1.17 1.17 0 0 1 1.52 0C14.51 3.81 17 5 19 5a1 1 0 0 1 1 1z" }], ["path", { d: "m9 12 2 2 4-4" }]],
    down: [["path", { d: "m6 9 6 6 6-6" }]]
  };
  function symbol(name) {
    return s("svg", { viewBox: "0 0 24 24", width: 20, height: 20, fill: "none", stroke: "currentColor", "stroke-width": 1.5, "stroke-linecap": "round", "stroke-linejoin": "round", "aria-hidden": "true" },
      LUCIDE[name].map(function (part) { return s(part[0], part[1]); }));
  }
  var ICONS = {
    good: ["M3.5 8.5l3 3 6-7"], bad: ["M4 4l8 8M12 4l-8 8"], warn: ["M8 3v6M8 12.4v.1"], none: ["M4 8h8"]
  };
  function icon(kind) {
    return s("svg", { viewBox: "0 0 16 16", width: 16, height: 16, "aria-hidden": "true" },
      s("path", { d: ICONS[kind][0], fill: "none", stroke: "currentColor", "stroke-width": 2, "stroke-linecap": "round", "stroke-linejoin": "round" }));
  }
  function state(kind, text) { return h("span", { "class": "state s-" + kind }, icon(kind), text); }
  function entity(id) { return DATA.entities.filter(function (e) { return e.id === id; })[0]; }
  function pipeline(id) { return DATA.pipelines.filter(function (p) { return p.id === id; })[0]; }
  function breakable(id) { return id.split("_").map(function (part, i) { return i ? ["_", h("wbr"), part] : part; }); }
  function entityLink(id) { return entity(id) ? h("a", { href: "#/dado/" + encodeURIComponent(id) }, id) : h("span", null, id || "–"); }
  function pipelineLink(id) { return h("a", { href: "#/pipeline/" + encodeURIComponent(id) }, breakable(id)); }
  function nodeLink(id) { return pipeline(id) ? pipelineLink(id) : entityLink(id); }
  function list(items, make) {
    if (!items.length) { return "nenhum"; }
    return items.map(function (item, i) { return [i ? ", " : "", make ? make(item) : item]; });
  }
  function table(columns, rows, empty) {
    if (!rows.length) { return h("div", { "class": "empty" }, empty); }
    return h("div", { "class": "scroll" }, h("table", null,
      h("thead", null, h("tr", null, columns.map(function (c) { return h("th", { scope: "col", "class": c[1] }, c[0]); }))),
      h("tbody", null, rows.map(function (row) {
        return h("tr", null, row.map(function (cell, i) { return h(i ? "td" : "th", { "class": columns[i][1], scope: i ? null : "row" }, cell); }));
      }))));
  }
  function facts(rows) { return h("dl", { "class": "facts" }, rows.filter(Boolean).map(function (row) { return [h("dt", null, row[0]), h("dd", null, row[1] || "–")]; })); }
  function copy(text) {
    if (!navigator.clipboard) { return null; }
    var button = h("button", { type: "button", "class": "btn", "aria-label": "Copiar o comando " + text }, "Copiar comando");
    button.addEventListener("click", function () {
      navigator.clipboard.writeText(text).then(function () {
        button.textContent = "Copiado";
        setTimeout(function () { button.textContent = "Copiar comando"; }, 1500);
      }, function () { button.textContent = "Não copiou"; });
    });
    return button;
  }
  function action(text) {
    if (!text) { return null; }
    return h("div", { "class": "fix" }, /^daedaluspy /.test(text) ? [h("code", null, text), copy(text)] : h("span", null, capital(text) + "."));
  }
  function showTip(text, x, y) {
    tip.textContent = text;
    tip.hidden = false;
    tip.style.left = Math.max(8, Math.min(x + 14, window.innerWidth - tip.offsetWidth - 8)) + "px";
    tip.style.top = (y + 18 + tip.offsetHeight > window.innerHeight ? y - tip.offsetHeight - 12 : y + 18) + "px";
  }
  function hideTip() { tip.hidden = true; }
  function hint(node, text) {
    node.addEventListener("mousemove", function (event) { showTip(text, event.clientX, event.clientY); });
    node.addEventListener("focus", function () { if (node.matches(":focus-visible")) { var box = node.getBoundingClientRect(); showTip(text, box.left, box.bottom); } });
    node.addEventListener("mouseleave", hideTip);
    node.addEventListener("blur", hideTip);
    return node;
  }
  function press(node, run) {
    node.addEventListener("click", function (event) { event.preventDefault(); run(); });
    if (node.namespaceURI === SVG) {
      set(node, { tabindex: 0, role: "button", "data-pick": true });
      node.addEventListener("keydown", function (event) { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); run(); } });
    }
    return node;
  }

  // --- escolhas: o clique no gráfico que filtra a lista --------------------------------------------
  function chosen(view) { return picks[view] = picks[view] || {}; }
  function has(view, key, value) { var p = chosen(view)[key]; return !!p && p.value === value; }
  function dim(view, key, value) { var p = chosen(view)[key]; return !!p && p.value !== value; }
  // Em qual lista cada escolha aparece: o clique já abre a aba certa e solta o que é de outra aba.
  var TAB_OF = { conformidade: { code: "Achados", cloud: "Nuvem contra o código", proof: "Medições" }, privacidade: { entity: "O que é tratado", category: "O que é tratado", base: "O que é tratado" } };
  function tabFor(view, key) {
    var own = TAB_OF[view];
    if (!own || !own[key]) { return; }
    filters[view + ".tab"] = own[key];
    Object.keys(chosen(view)).forEach(function (k) { if (own[k] !== own[key]) { delete chosen(view)[k]; } });
  }
  function toggle(view, key, value, label, focus) {
    tabFor(view, key);
    if (has(view, key, value)) { delete chosen(view)[key]; } else { chosen(view)[key] = { value: value, label: label || String(value) }; }
    redraw(focus || key + ":" + value);
  }
  function passes(view, item, tests) {
    return Object.keys(tests).every(function (key) { var p = chosen(view)[key]; return !p || tests[key](item, p.value); });
  }
  function go(view, key, value, label) { picks[view] = {}; if (key) { picks[view][key] = { value: value, label: label || String(value) }; tabFor(view, key); } location.hash = "#/" + view; }
  function redraw(key) {
    render(true);
    [].slice.call(main.querySelectorAll("[data-key]")).some(function (node) { if (node.getAttribute("data-key") !== key) { return false; } node.focus({ preventScroll: true }); return true; });
  }

  // --- estrutura da tela -----------------------------------------------------------------------
  function segmented(name, options, value, change) {
    return h("div", { "class": "seg", role: "group", "aria-label": name }, options.map(function (o) {
      var button = h("button", { type: "button", "aria-pressed": o[0] === value ? "true" : "false", "data-key": name + ":" + o[0] }, o[1]);
      button.addEventListener("click", function () { change(o[0]); redraw(name + ":" + o[0]); });
      return button;
    }));
  }
  function choice(view, name, options) {  // um botão de modo dentro do cartão; devolve o valor atual e o controle
    var key = view + "." + name, value = filters[key] || options[0][0];
    return { value: value, control: segmented(name, options, value, function (v) { filters[key] = v; }) };
  }
  function picker(name, options, value, all, change) {
    var select = h("select", { "data-key": "scope:" + name }, all && h("option", { value: "" }, all), options.map(function (o) { return h("option", { value: o, selected: o === value }, o); }));
    select.addEventListener("input", function () { change(select.value); redraw("scope:" + name); });
    return h("label", null, name, select);
  }
  function enter(name) {  // troca de ambiente; o que não existe lá sai do filtro
    scope.env = name;
    DATA = PAGE[name];
    if (scope.domain && !DATA.entities.some(function (e) { return e.domain === scope.domain; })) { scope.domain = ""; }
    if (scope.cloud && !DATA.entities.some(function (e) { return e.home === scope.cloud; })) { scope.cloud = ""; }
    try { localStorage.setItem("daedaluspy-ambiente", name); } catch (error) { /* navegador sem armazenamento */ }
  }
  function within(name, read) { var now = DATA; DATA = PAGE[name]; try { return read(); } finally { DATA = now; } }
  // use: "domain" (com a nuvem) e "days" ligam os controles que valem para a tela inteira
  function top(title, text, use, back) {
    var domains = unique(DATA.entities.concat(DATA.pipelines).map(function (e) { return e.domain; })).sort(), clouds = unique(DATA.entities.map(function (e) { return e.home; })).sort(), controls = [], names = Object.keys(PAGE);
    if (use === "alone") { names = []; }
    if (names.length > 1 && names.length < 5) { controls.push(h("div", { "class": "field" }, "Ambiente", segmented("Ambiente", names.map(function (n) { return [n, n]; }), scope.env, enter))); }
    else if (names.length > 4) { controls.push(picker("Ambiente", names, scope.env, null, enter)); }
    if (/domain/.test(use || "") && domains.length > 1) {
      controls.push(picker("Domínio", domains, scope.domain, "Todos", function (v) { scope.domain = v; }));
    }
    if (/domain/.test(use || "") && clouds.length > 1) { controls.push(picker("Nuvem", clouds, scope.cloud, "Todas", function (v) { scope.cloud = v; })); }
    if (/days/.test(use || "")) { controls.push(h("div", { "class": "field" }, "Período", segmented("Período", [[7, "7 dias"], [14, "14 dias"], [30, "30 dias"], [90, "90 dias"]], scope.days, function (v) { scope.days = v; }))); }
    return h("header", { "class": "top" }, h("div", null, back && h("p", { "class": "crumb" }, h("a", { href: back[0] }, back[1])), h("h1", null, title), text && h("p", { "class": "soft" }, text)), controls.length > 0 && h("div", { "class": "controls" }, controls));
  }
  function panel() { return h("div", { "class": "bento" }, [].slice.call(arguments)); }
  function card(shape, title, text, body, control) { return h("section", { "class": "card " + shape }, h("header", null, h("div", null, h("h2", null, title), text && h("p", null, text)), control), h("div", { "class": "fill" }, body)); }
  function below(view, title, content) {
    var mine = chosen(view), keys = Object.keys(mine);
    return h("section", { "class": "under" }, h("header", null, h("h2", null, title), keys.map(function (key) {
      var chip = h("button", { type: "button", "class": "chip", "aria-label": "Tirar o filtro " + mine[key].label }, mine[key].label);
      chip.addEventListener("click", function () { delete mine[key]; redraw(); });
      return chip;
    }), keys.length > 1 && (function () { var all = h("button", { type: "button", "class": "chip clear" }, "Limpar tudo"); all.addEventListener("click", function () { picks[view] = {}; redraw(); }); return all; })()), content);
  }
  // parts = [[nome, quantidade ou null, função que monta]]
  function tabs(view, parts) {
    parts = parts.filter(Boolean);
    var now = parts.filter(function (p) { return p[0] === filters[view + ".tab"]; })[0] || parts[0];
    return [h("div", { "class": "tabs", role: "group", "aria-label": "Listas desta tela" }, parts.map(function (p) {
      var button = h("button", { type: "button", "aria-pressed": p === now ? "true" : "false", "data-key": "tab:" + p[0] }, p[0], p[1] !== null && h("span", null, number(p[1])));
      button.addEventListener("click", function () { filters[view + ".tab"] = p[0]; redraw("tab:" + p[0]); });
      return button;
    })), now[2]()];
  }
  function searchable(view, items, placeholder, text, draw) {
    var out = h("div"), count = h("span", { "class": "result", role: "status" }), input = h("input", { type: "search", value: filters[view + ".text"] || "", placeholder: placeholder });
    function update() {
      var wanted = fold(input.value), found = items.filter(function (item) { return !wanted || fold(text(item)).indexOf(wanted) >= 0; });
      filters[view + ".text"] = input.value;
      count.textContent = found.length === items.length ? number(items.length) + " na lista" : number(found.length) + " de " + number(items.length);
      out.textContent = "";
      put(out, [draw(found.slice(0, 200)), found.length > 200 && h("p", { "class": "soft small" }, "Mostrando 200. Use a busca ou os gráficos para ver os outros.")]);
    }
    input.addEventListener("input", update);
    update();
    return [items.length > 5 || input.value ? h("div", { "class": "filters" }, h("label", null, "Buscar", input), count) : null, out];
  }

  // --- gráficos: todos usam as tintas do cartão ----------------------------------------------------
  // A cor de situação sai da meta e da tolerância do indicador, e nunca do gosto de quem desenhou a tela.
  function grade(value, target, tolerance) { return value === null || value === undefined ? "none" : value >= target ? "good" : value >= tolerance ? "warn" : "bad"; }
  function scoreGrade(value) { return grade(value, DATA.indicators.score[0], DATA.indicators.score[1]); }
  function tint(node, kind) { node.classList.add("t-" + kind); return node; }
  var COLOR = { good: "var(--good)", warn: "var(--warn)", bad: "var(--bad)", none: "var(--none)", series: "var(--series)" };
  var watcher = new ResizeObserver(function (entries) {
    entries.forEach(function (entry) {
      var node = entry.target, width = Math.floor(entry.contentRect.width);
      if (width > 0 && node.drawn !== width) { node.drawn = width; node.textContent = ""; put(node, [node.draw(width)]); }
    });
  });
  function plot(height, draw) {
    var node = h("div", { "class": "plot" });
    node.style.height = height + "px";
    node.draw = function (width) { return draw(width, height); };
    watcher.observe(node);
    return node;
  }
  function nothing(text) { return h("p", { "class": "nothing" }, text); }
  function legend(items) { return h("div", { "class": "legend" }, items.map(function (i) { var key = h("i"); key.style.background = i[1]; return h("span", null, key, i[0]); })); }
  function nice(max) {
    var step = Math.pow(10, Math.floor(Math.log10(Math.max(max, 1))));
    return Math.max([1, 2, 4, 5, 8, 10].map(function (m) { return m * step; }).filter(function (v) { return v >= max; })[0], 2);
  }
  function arc(radius, width, color, from, share) {
    var length = 2 * Math.PI * radius;
    return s("circle", { "class": "arc", cx: 110, cy: 110, r: radius, fill: "none", stroke: color, "stroke-width": width, "stroke-dasharray": Math.max(length * share - (share < 1 ? 2.5 : 0), 0) + " " + length, transform: "rotate(" + (360 * from - 90) + " 110 110)" });
  }
  // parts = [{ key, label, value, color, tip }]
  function donut(name, parts, middle, under, view, key, run) {
    var total = sum(parts, function (p) { return p.value; }), at = 0;
    if (!total) { return nothing("Ainda não há o que mostrar aqui."); }
    var svg = s("svg", { viewBox: "0 0 220 220", role: "group", "aria-label": name }, s("circle", { cx: 110, cy: 110, r: 88, fill: "none", stroke: "var(--track)", "stroke-width": 24 }));
    function act(p) { return function () { if (run) { run(p); } else { toggle(view, key, p.key, p.label); } }; }
    parts.forEach(function (p) {
      if (!p.value) { return; }
      var ring = hint(press(arc(88, 24, p.color, at / total, p.value / total), act(p)), p.label + "\n" + number(p.value) + " (" + percent(p.value, total) + ")");
      set(ring, { "aria-label": p.label + ": " + p.value });
      if (view && dim(view, key, p.key)) { ring.classList.add("dim"); }
      put(svg, [ring]);
      at += p.value;
    });
    put(svg, [s("text", { "class": "mid", x: 110, y: 120, "text-anchor": "middle" }, middle), s("text", { "class": "under", x: 110, y: 144, "text-anchor": "middle" }, under)]);
    return h("div", { "class": "round" }, svg, h("div", { "class": "key" }, parts.map(function (p) {
      var dot = h("i");
      dot.style.background = p.color;
      return press(h("button", { type: "button", "class": "pick" + (view && dim(view, key, p.key) ? " dim" : ""), "aria-pressed": view ? String(has(view, key, p.key)) : null, "data-key": key + ":" + p.key }, dot, h("span", null, p.label), h("b", null, number(p.value))), act(p));
    })));
  }
  // rows = [{ key, label, value (texto), parts: [[n, cor]], max, tip, ticks: [[posição 0..1, classe]], never }]
  function bars(name, rows, view, key, run, whole) {
    if (!rows.length) { return nothing("Ainda não há o que mostrar aqui."); }
    var max = Math.max.apply(null, rows.map(function (r) { return r.max || sum(r.parts, function (p) { return p[0]; }); }).concat(1e-9));
    return h("div", { "class": "bars" + (rows.length > 8 && !whole ? " long" : ""), role: "group", "aria-label": name }, rows.map(function (r) {
      var track = h("span", { "class": "track" + (r.open ? " open" : "") + (r.never ? " never" : "") }, r.parts.map(function (p) {
        if (!p[0]) { return null; }
        var bar = h("i", { "width%": 100 * p[0] / (r.max || max) });
        bar.style.background = p[1];
        return bar;
      }), (r.ticks || []).map(function (t) { var tick = h("u", { "class": t[1] }); tick.style.left = "calc(" + 100 * t[0] + "% - 1px)"; return tick; }));
      var inside = [h("span", { "class": "label" }, r.label), track, h("span", { "class": "value" }, r.value)];
      if (!view && !run) { return hint(h("div", null, inside), r.tip); }
      return hint(press(h("button", { type: "button", "class": "pick" + (view && dim(view, key, r.key) ? " dim" : ""), "aria-pressed": view ? String(has(view, key, r.key)) : null, "data-key": key + ":" + r.key }, inside), function () { if (run) { run(r); } else { toggle(view, key, r.key, r.name || r.label); } }), r.tip);
    }));
  }
  function yGrid(svg, W, left, topPad, plotH, low, high) {
    [low, (low + high) / 2, high].forEach(function (v) {
      var y = topPad + plotH * (1 - (v - low) / (high - low));
      put(svg, [s("line", { x1: left, x2: W, y1: y, y2: y, stroke: v === low ? "var(--axis)" : "var(--line)" }), s("text", { x: left - 8, y: y + 4, "text-anchor": "end" }, number(v, high - low < 4 ? 1 : 0))]);
    });
  }
  // groups = [{ key, label, tip, parts: [[n, cor]], alert }]
  function columns(name, groups, height, view, key, run) {
    if (!groups.some(function (g) { return g.parts.length; })) { return nothing("Nenhuma execução guardada neste período."); }
    return plot(height, function (W, H) {
      var left = 44, bottom = 24, topPad = 10, plotH = H - bottom - topPad, max = nice(Math.max.apply(null, groups.map(function (g) { return sum(g.parts, function (p) { return p[0]; }); })));
      var band = (W - left) / groups.length, width = Math.min(38, band * 0.68), every = Math.ceil(groups.length / Math.max(3, Math.floor((W - left) / 58)));
      var svg = s("svg", { width: W, height: H, role: "group", "aria-label": name });
      yGrid(svg, W, left, topPad, plotH, 0, max);
      groups.forEach(function (g, i) {
        var x = left + band * i, y = topPad + plotH;
        var group = s("g", { "class": view && dim(view, key, g.key) ? "dim" : null, "aria-label": g.tip.replace(/\n/g, ", "), "data-key": key + ":" + g.key }, s("rect", { "class": "slot", x: x, y: topPad, width: band, height: plotH, fill: "transparent" }));
        g.parts.forEach(function (p, k) {
          if (!p[0]) { return; }
          var size = Math.max(plotH * p[0] / max, 3);
          y -= size;
          put(group, [s("rect", { "class": "col", x: x + (band - width) / 2, y: y, width: width, height: Math.max(size - (k < g.parts.length - 1 ? 2 : 0), 1), fill: p[1] })]);
        });
        if (g.alert) { put(group, [s("path", { d: "M" + (x + band / 2 - 5) + " " + (topPad + plotH - 16) + "l10 10m0 -10l-10 10", stroke: "var(--bad)", "stroke-width": 3 })]); }
        put(svg, [g.parts.length || g.alert ? hint(press(group, function () { if (run) { run(g); } else { toggle(view, key, g.key, g.name || g.label); } }), g.tip) : group]);
        if (i % every === (groups.length - 1) % every) { put(svg, [s("text", { "class": view && has(view, key, g.key) ? "strong" : null, x: x + band / 2, y: H - 6, "text-anchor": "middle" }, g.label)]); }
      });
      return svg;
    });
  }
  // series = [{ key, name, points: { dia: valor } }]; uma escolhida fica na cor do cartão, as outras recuam
  function lines(name, days, series, height, options) {
    series = series.filter(function (one) { return days.some(function (d) { return one.points[d] !== undefined && one.points[d] !== null; }); });
    if (!series.length) { return nothing("Ainda não há medição neste período."); }
    return plot(height, function (W, H) {
      var left = 44, right = 12, bottom = 24, topPad = 12, plotH = H - bottom - topPad, values = [];
      series.forEach(function (one) { days.forEach(function (d) { if (one.points[d] !== undefined && one.points[d] !== null) { values.push(one.points[d]); } }); });
      if (!options.focus && series.length > 1 && options.mean) {
        var mean = {};
        days.forEach(function (d) { mean[d] = average(series.map(function (one) { return one.points[d]; })); });
        series = series.concat({ key: "", name: options.mean, points: mean, fixed: true });
      }
      var high = options.high || nice(Math.max.apply(null, values)), low = options.low ? options.low(Math.min.apply(null, values)) : 0;
      function X(i) { return left + 8 + (W - left - right - 8) * (days.length > 1 ? i / (days.length - 1) : 0.5); }
      function Y(v) { return topPad + plotH * (1 - (v - low) / (high - low)); }
      var svg = s("svg", { width: W, height: H, role: "img", "aria-label": name, tabindex: 0 }), every = Math.ceil(days.length / Math.max(3, Math.floor(W / 64)));
      yGrid(svg, W, left, topPad, plotH, low, high);
      days.forEach(function (d, i) { if (i % every === (days.length - 1) % every) { put(svg, [s("text", { x: X(i), y: H - 6, "text-anchor": i === days.length - 1 ? "end" : "middle" }, day(d).slice(0, 5))]); } });
      var drawn = {}, focus = options.focus || (series.some(function (one) { return one.fixed; }) ? "" : undefined), ordered = series.slice().sort(function (a, b) { return (a.key === focus) - (b.key === focus); });
      ordered.forEach(function (one) {
        var strong = series.length === 1 || one.key === focus, color = strong ? "var(--focal)" : "var(--axis)", path = "", area = "", pen = "M", dots = [], first = null, last = null;
        function close() { if (first !== last) { area += "L" + last + " " + Y(low) + "L" + first + " " + Y(low) + "z"; } first = null; pen = "M"; }
        days.forEach(function (d, i) {
          var v = one.points[d];
          if (v === undefined || v === null) { if (one.broken && one.broken[d]) { close(); } return; }
          path += pen + X(i) + " " + Y(v); area += pen + X(i) + " " + Y(v); pen = "L"; first = first === null ? X(i) : first; last = X(i);
          dots.push(strong && s("circle", { cx: X(i), cy: Y(v), r: days.length > 45 ? 2 : 4, fill: color, stroke: "var(--card)", "stroke-width": 1.5 }));
        });
        close();
        put(svg, [strong && dots.length > 1 && s("path", { d: area, fill: color, opacity: 0.12 }),
          s("path", { d: path, fill: "none", stroke: color, "stroke-width": strong ? 3 : 1.5, opacity: strong ? 1 : 0.55, "stroke-linejoin": "round" }), dots]);
        if (one.key !== undefined) { drawn[one.key] = path; }
      });
      var near = s("path", { fill: "none", stroke: "var(--ink)", "stroke-width": 3, "stroke-linejoin": "round", visibility: "hidden" }), closest = null;
      put(svg, [near]);
      var cursor = s("line", { y1: topPad, y2: topPad + plotH, stroke: "var(--ink)", "stroke-dasharray": "3 3", visibility: "hidden" }), at = days.length - 1;
      put(svg, [cursor]);
      function show(i, x, y, level) {
        at = i;
        set(cursor, { x1: X(i), x2: X(i), visibility: "visible" });
        var rows = series.filter(function (one) { return one.points[days[i]] !== undefined && one.points[days[i]] !== null; }).sort(function (a, b) { return (b.key === focus) - (a.key === focus) || a.points[days[i]] - b.points[days[i]]; });
        closest = null;
        if (level !== undefined && series.length > 1 && rows.length) {
          closest = rows.slice().sort(function (a, b) { return Math.abs(Y(a.points[days[i]]) - level) - Math.abs(Y(b.points[days[i]]) - level); })[0];
          set(near, { d: drawn[closest.key], visibility: "visible" });
          rows = [closest];
        }
        showTip(day(days[i]) + "\n" + (rows.length ? rows.slice(0, 8).map(function (one) { return one.name + ": " + options.format(one.points[days[i]]); }).join("\n") + (rows.length > 8 ? "\ne mais " + (rows.length - 8) : "") + (closest && options.pick && !closest.fixed ? "\nClique para destacar" : "") : "sem medição"), x, y);
      }
      function leave() { set(cursor, { visibility: "hidden" }); set(near, { visibility: "hidden" }); hideTip(); }
      if (options.pick) { svg.style.cursor = "pointer"; svg.addEventListener("click", function () { if (closest && !closest.fixed) { options.pick(closest); } }); }
      svg.addEventListener("mousemove", function (event) { var x = event.clientX - svg.getBoundingClientRect().left; show(Math.max(0, Math.min(days.length - 1, Math.round((x - left - 8) / Math.max(1, W - left - right - 8) * (days.length - 1)))), event.clientX, event.clientY, event.clientY - svg.getBoundingClientRect().top); });
      svg.addEventListener("keydown", function (event) { if (event.key === "ArrowLeft" || event.key === "ArrowRight") { event.preventDefault(); var box = svg.getBoundingClientRect(), i = Math.max(0, Math.min(days.length - 1, at + (event.key === "ArrowLeft" ? -1 : 1))); show(i, box.left + X(i), box.top + topPad); } });
      svg.addEventListener("mouseleave", leave); svg.addEventListener("blur", leave);
      return svg;
    });
  }
  var DIMENSIONS = ["completude", "unicidade", "validade", "consistência", "atualidade"];
  function rings(values, middle, under, view) {
    var svg = s("svg", { viewBox: "0 0 220 220", role: "img", "aria-label": "Nota por dimensão" });
    DIMENSIONS.forEach(function (d, i) {
      var v = values[d], radius = 102 - i * 13;
      put(svg, [s("circle", { cx: 110, cy: 110, r: radius, fill: "none", stroke: "var(--track)", "stroke-width": 9, "stroke-dasharray": v === null || v === undefined ? "2 5" : null })]);
      if (v) { var ring = hint(arc(radius, 9, COLOR[scoreGrade(v)], 0, v / 100), capital(d) + "\n" + number(v, 1) + " de 100"); if (view && dim(view, "dimension", d)) { ring.classList.add("dim"); } put(svg, [ring]); }
    });
    put(svg, [s("text", { "class": "mid", x: 110, y: 120, "text-anchor": "middle" }, middle)]);
    return h("div", { "class": "round" }, svg, h("div", { "class": "key" }, DIMENSIONS.map(function (d) {
      var v = values[d], none = v === null || v === undefined, dot = h("i");
      dot.style.background = none ? "var(--track)" : COLOR[scoreGrade(v)];
      var node = h("button", { type: "button", "class": "pick" + (view && dim(view, "dimension", d) ? " dim" : ""), "aria-pressed": view ? String(has(view, "dimension", d)) : null, "data-key": "dimension:" + d, disabled: !view }, dot, h("span", null, capital(d)), h("b", null, none ? "sem regra" : number(v, 1)));
      return view ? press(node, function () { toggle(view, "dimension", d, capital(d)); }) : node;
    }), under && h("p", { "class": "small soft" }, under)));
  }

  // --- o que os dados dizem ------------------------------------------------------------------------
  function inScope(item) { return (!scope.domain || item.domain === scope.domain) && (!scope.cloud || item.home === scope.cloud); }
  function entities() { return DATA.entities.filter(inScope); }
  function pipelines() { return DATA.pipelines.filter(inScope); }
  function iso(date) { return date.toISOString().slice(0, 10); }
  // Todos os dias do período, com ou sem execução: um buraco no calendário também é informação.
  function calendar(dates) {
    var known = dates.filter(Boolean).sort();
    if (!known.length) { return []; }
    var end = new Date(known[known.length - 1].slice(0, 10) + "T00:00:00Z"), days = [], first = known[0].slice(0, 10);
    for (var i = scope.days - 1; i >= 0; i -= 1) { var d = iso(new Date(end - i * 864e5)); if (d >= first || scope.days <= 14) { days.push(d); } }
    return days;
  }
  function runsOf(items) {
    return items.reduce(function (found, p) { return found.concat(p.runs); }, []).sort(function (a, b) { return String(b.started_at).localeCompare(String(a.started_at)) || String(b.date).localeCompare(String(a.date)); });
  }
  function daysOf(items) { return calendar(runsOf(items).map(function (r) { return r.date; })); }
  // O que vale para um pipeline numa data: a falha aberta, ou a última execução.
  function valid(p, date) { return DATA.open_failures.filter(function (r) { return r.pipeline === p.id && r.date === date; })[0] || p.runs.filter(function (r) { return r.date === date; })[0]; }
  function runKind(run) { return run.ok ? "ok" : run.redone ? "redone" : "open"; }
  var GROUPS = { "Guarda": "Privacidade", "Código": "Conformidade", "Nuvem": "Conformidade", "Lake": "Conformidade" };
  function groupOf(item) { return GROUPS[item.area] || item.area; }
  function belongs(id) { var item = entity(id) || pipeline(id); return !!item && inScope(item); }
  function scoped() { return !!(scope.domain || scope.cloud); }
  function attention() { return DATA.attention.filter(function (i) { return !scoped() || (i.target && belongs(i.target.id)); }); }
  function byDomain(e) { return e.domain || "sem domínio"; }
  function qualityState(e) {
    var q = e.quality;
    if (!e.measurable) { return ["none", "Arquivo sem colunas"]; }
    if (!q || q.score === null) { return ["none", "Sem medição"]; }
    return q.status === "reprovada" ? ["bad", "Reprovada"] : q.failing.length ? ["warn", "Com aviso"] : ["good", "Aprovada"];
  }
  function freshState(e) {
    var f = e.freshness;
    if (!f || f.status === "none") { return ["none", f ? "Sem prazo" : "Sem medição"]; }
    if (f.status !== f.measured_status) { return ["warn", "Medir de novo"]; }
    return f.status === "ok" ? ["good", "No prazo"] : f.status === "warn" ? ["warn", "Perto do limite"] : ["bad", "Atrasada"];
  }
  function cloudState(e) { return e.cloud === "conforme" ? ["good", "Conforme"] : e.cloud === "não conforme" ? ["bad", "Não conforme na nuvem"] : ["none", e.cloud ? "Não verificada" : "Sem auditoria"]; }
  function loadState(e) { return DATA.open_failures.some(function (r) { return e.produced_by.indexOf(r.pipeline) >= 0; }) ? ["bad", "Carga com falha"] : ["good", "Carga em dia"]; }
  function show(pair) { return state(pair[0], pair[1]); }
  function troubles(e) { return [qualityState(e), freshState(e), cloudState(e), loadState(e)].filter(function (x) { return x[0] === "bad" || x[0] === "warn"; }).sort(function (a, b) { return (a[0] !== "bad") - (b[0] !== "bad"); }); }
  function health(e) { var t = troubles(e); return t.some(function (x) { return x[0] === "bad"; }) ? "bad" : t.length ? "warn" : !e.measurable || e.quality && e.quality.score !== null ? "good" : "none"; }
  var HEALTH = [["good", "Em ordem"], ["warn", "Com aviso"], ["bad", "Com problema"], ["none", "Sem medição"]];
  function healthName(kind) { return HEALTH.filter(function (x) { return x[0] === kind; })[0][1]; }
  function healthParts(items) { return HEALTH.map(function (x) { return { key: x[0], label: x[1], color: COLOR[x[0]], value: items.filter(function (e) { return health(e) === x[0]; }).length }; }); }
  function healthCell(e) { var t = troubles(e); return t.length ? h("div", { "class": "states" }, t.map(show)) : state(health(e), healthName(health(e))); }
  function average(values) { values = values.filter(function (v) { return v !== null && v !== undefined; }); return values.length ? sum(values, function (v) { return v; }) / values.length : null; }
  function scoreOf(e, dimension) { var q = e.quality; return !q ? null : dimension ? q.dimensions[dimension] : q.score; }
  function proof(id) { return DATA.evidence.filter(function (e) { return e.id === id; })[0]; }
  var CLASSES = { "public": "pública", internal: "interna", confidential: "confidencial", restricted: "restrita" };
  var TIERS = { raw: "Bruta (raw)", clear: "Tratada (clear)", model: "Modelo (model)" };
  function tier(e) { return TIERS[e.tier] || e.tier || "–"; }

  // --- gráficos usados em mais de uma tela -------------------------------------------------------------
  function heat(view, items, days, metric) {
    if (!days.length) { return nothing("Nenhuma execução guardada. Rode daedaluspy run <pipeline> --date <data>."); }
    var measure = metric === "linhas" ? function (r) { return r.rows || 0; } : function (r) { return r.duration_s || 0; };
    return h("div", { "class": "heat days" + (items.length > 9 ? " dense" : "") }, h("table", null, h("thead", null, h("tr", null, h("th", { scope: "col" }, "Pipeline"), days.map(function (d) {
      return h("th", { scope: "col" }, press(h("button", { type: "button", "class": "pick", "aria-pressed": String(has(view, "date", d)), "data-key": "date:" + d }, day(d).slice(0, 5)), function () { toggle(view, "date", d, "Dado de " + day(d)); }));
    }))), h("tbody", null, items.map(function (p) {
      var most = Math.max.apply(null, p.runs.map(measure).concat(1e-9));  // a cor compara os dias do mesmo pipeline
      return h("tr", null, h("th", { scope: "row" }, press(h("button", { type: "button", "class": "pick", "aria-pressed": String(has(view, "pipeline", p.id)), "data-key": "pipeline:" + p.id }, breakable(p.id)), function () { toggle(view, "pipeline", p.id); })), days.map(function (d) {
        var run = valid(p, d), faded = dim(view, "pipeline", p.id) || dim(view, "date", d);
        if (!run) { return h("td", null, h("span", { "class": "cell void" + (faded ? " dim" : ""), role: "img", "aria-label": "sem execução em " + day(d) })); }
        var text = p.id + ", dado de " + day(d) + "\n" + (run.ok ? "Concluída" : "Falhou. " + (run.plain || "")) + "\n" + many(run.rows || 0, "linha") + ", " + seconds(run.duration_s);
        var share = measure(run) / most, node = h("button", { type: "button", "class": "cell " + (!run.ok ? "ko" : metric === "situação" ? "ok" : "") + (faded ? " dim" : ""), "aria-label": text.replace(/\n/g, ", "), "data-key": "cell:" + p.id + d, "aria-pressed": String(has(view, "date", d) && has(view, "pipeline", p.id)) },
          !run.ok || metric === "situação" ? icon(run.ok ? "good" : "bad") : metric === "linhas" ? number(run.rows) : number(run.duration_s, 1));
        if (run.ok && metric !== "situação") { node.style.background = "color-mix(in srgb, var(--series) " + Math.round(8 + 84 * share) + "%, var(--card))"; node.style.color = share > 0.5 ? "var(--on-series)" : "var(--ink)"; }
        return h("td", null, hint(press(node, function () {
          var same = has(view, "date", d) && has(view, "pipeline", p.id);
          picks[view] = same ? {} : { pipeline: { value: p.id, label: p.id }, date: { value: d, label: "Dado de " + day(d) } };
          redraw("cell:" + p.id + d);
        }), text));
      }));
    }))));
  }
  function freshBars(items, view) {
    var rows = items.filter(function (e) { return e.freshness && e.freshness.error_after_hours && e.freshness.age_hours !== null; }).sort(function (a, b) { return b.freshness.age_hours / b.freshness.error_after_hours - a.freshness.age_hours / a.freshness.error_after_hours; });
    if (!rows.length) { return nothing(items.some(function (e) { return e.freshness; }) ? "Nenhuma entidade tem prazo de atualização declarado." : "Sem medição. Rode daedaluspy freshness."); }
    return bars("Idade do dado contra o prazo", rows.map(function (e) {
      var f = e.freshness, limit = f.error_after_hours, top = 1.15, share = Math.min(f.age_hours / limit, top), kind = freshState(e)[0];
      return { key: e.id, label: e.id, value: hours(f.age_hours), max: top, parts: [[Math.max(share, 0.012), kind === "good" ? COLOR.series : COLOR[kind]]], ticks: [f.warn_after_hours ? [f.warn_after_hours / limit / top, "soft"] : null, [1 / top, ""]].filter(Boolean),
        tip: e.id + "\n" + freshState(e)[1] + ", gravada há " + hours(f.age_hours) + "\nAviso depois de " + hours(f.warn_after_hours) + ", atrasada depois de " + hours(limit) };
    }), view, "entity", view ? null : function (r) { location.hash = "#/dado/" + encodeURIComponent(r.key); });
  }
  function proofBars(open) {
    return bars("Validade das medições", DATA.evidence.map(function (e) {
      var share = e.age_hours === null ? 0 : e.age_hours / 24 / e.max_age_days;
      return { key: e.id, label: e.title, never: e.age_hours === null, value: e.age_hours === null ? "nunca" : hours(e.age_hours), max: 1.15, parts: [[e.age_hours === null ? 0 : Math.max(0.012, Math.min(share, 1.15)), share > 1 ? COLOR.warn : COLOR.series]], ticks: [[1 / 1.15, ""]],
        tip: e.title + "\n" + (e.at ? "Medida " + ago(e.at) : "Nunca medida aqui") + ", vale por " + many(e.max_age_days, "dia") + "\n" + e.command };
    }), open ? null : "conformidade", "proof", open && function (r) { go("conformidade", "proof", r.key, r.label); });
  }
  function reach(id, edges) {  // tudo o que alimenta e tudo o que depende de um nó
    var found = {};
    function walk(from, to) { var queue = [id]; found[id] = true; var seen = {}; while (queue.length) { var at = queue.pop(); if (seen[at]) { continue; } seen[at] = true; found[at] = true; edges.forEach(function (e) { if (e[from] === at) { queue.push(e[to]); } }); } }
    walk("source", "target"); walk("target", "source");
    return found;
  }
  function graph(nodes, edges, selected, onPick) {
    var level = {}, rows = {}, place = {}, W = 250, H = 54, GX = 74, GY = 18;
    nodes.forEach(function (n) { level[n.id] = 0; });
    for (var turn = 0, changed = true; changed && turn < nodes.length; turn += 1) {
      changed = false;
      edges.forEach(function (e) { if (level[e.target] < level[e.source] + 1) { level[e.target] = level[e.source] + 1; changed = true; } });
    }
    var layers = [], drawn = [];
    nodes.forEach(function (n) { (layers[level[n.id]] = layers[level[n.id]] || []).push(n); });
    layers = layers.filter(Boolean);
    layers.forEach(function (layer, x) {
      if (x) {
        layer.forEach(function (n) {
          var from = edges.filter(function (e) { return e.target === n.id && rows[e.source] !== undefined; }).map(function (e) { return rows[e.source]; });
          n.weight = from.length ? average(from) : 1e6;
        });
        layer.sort(function (a, b) { return a.weight - b.weight; });
      }
      layer.forEach(function (n, y) { rows[n.id] = y; });
    });
    var tallest = Math.max.apply(null, layers.map(function (l) { return l.length; }).concat(1)), bad = {};
    layers.forEach(function (layer, x) { layer.forEach(function (n, y) { place[n.id] = [3 + x * (W + GX), 3 + (tallest - layer.length) * (H + GY) / 2 + y * (H + GY)]; }); });
    DATA.attention.forEach(function (a) { if (a.severity === "critical" && a.target) { bad[a.target.id] = true; } });
    var width = layers.length * (W + GX) - GX + 6, height = tallest * (H + GY) - GY + 6, svg = s("svg", { width: width, height: height, viewBox: "0 0 " + width + " " + height, role: "group", "aria-label": "Grafo de linhagem" });
    function light(id) {
      var on = id ? reach(id, edges) : null;
      drawn.forEach(function (d) { var hit = on && d.ids.every(function (i) { return on[i]; }); d.node.classList.toggle("off", !!on && !hit); if (d.ids.length > 1) { d.node.classList.toggle("on", !!hit); } });
    }
    edges.forEach(function (e) {
      var a = place[e.source], b = place[e.target], x1 = a[0] + W, y1 = a[1] + H / 2, x2 = b[0], y2 = b[1] + H / 2, mid = (x1 + x2) / 2, path = s("path", { d: "M" + x1 + " " + y1 + "C" + mid + " " + y1 + " " + mid + " " + y2 + " " + x2 + " " + y2 });
      drawn.push({ node: path, ids: [e.source, e.target] });
      put(svg, [path]);
    });
    nodes.forEach(function (n) {
      var at = place[n.id], label = n.id.length > 31 ? n.id.slice(0, 30) + "…" : n.id, kind = n.type === "pipeline" ? "Pipeline" : n.type === "service" ? "Serviço" : tier(n) + (n.pii ? ", dado pessoal" : "");
      var box = press(s("g", { "class": n.type + (bad[n.id] ? " bad" : "") + (selected === n.id ? " chosen" : ""), "aria-label": n.id + ", " + kind + (bad[n.id] ? ", problema crítico" : ""), "data-key": "node:" + n.id },
        s("rect", { x: at[0], y: at[1], width: W, height: H }), s("text", { x: at[0] + 13, y: at[1] + 23 }, label), s("text", { "class": "sub", x: at[0] + 13, y: at[1] + 41 }, kind)), function () { onPick(n.id); });
      box.addEventListener("mouseenter", function () { light(n.id); }); box.addEventListener("focus", function () { light(n.id); });
      box.addEventListener("mouseleave", function () { light(selected); }); box.addEventListener("blur", function () { light(selected); });
      drawn.push({ node: box, ids: [n.id] });
      put(svg, [box]);
    });
    light(selected);
    return h("div", { "class": "flow" }, svg);
  }

  // --- listas --------------------------------------------------------------------------------------
  function runState(run) { return run.ok ? state("good", "Concluída") : state("bad", run.status === "failed" ? "Falhou" : run.status || "Sem status"); }
  function written(run) {
    return [number(run.rows), run.files_ok + run.files_failed > 0 && h("div", { "class": "small soft" }, many(run.files_ok, "arquivo ok", "arquivos ok") + ", " + number(run.files_failed) + " com falha")];
  }
  function runDetail(run) {
    var parts = [run.plain && h("p", { "class": "detail" }, run.plain, run.redone && " A data já foi refeita.")];
    if (run.error || run.file_errors.length || run.steps.length) {
      parts.push(h("details", { "class": "more small" }, h("summary", null, run.ok ? "Ver os passos" : "Ver o erro e os passos"), h("div", { "class": "steps" },
        run.error && h("p", { "class": "detail" }, run.error), !run.redone && action(run.command),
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
    var columnsOf = [["Situação"], withPipeline && ["Pipeline", "name"], ["Data do dado"], ["Duração", "num"], ["Linhas gravadas", "num"], ["O que aconteceu", "wide"]].filter(Boolean);
    return table(columnsOf, runs.map(function (run) {
      return [runState(run), withPipeline && pipelineLink(run.pipeline), [day(run.date), h("div", { "class": "small soft keep" }, "rodou em " + moment(run.started_at))], seconds(run.duration_s), written(run), runDetail(run)].filter(function (c) { return c !== false && c !== undefined; });
    }), "Nenhuma execução guardada aqui.");
  }
  var LEVEL = { critical: ["bad", "Crítico"], warning: ["warn", "Atenção"], info: ["none", "Aviso"] };
  function todo(items) {
    if (!items.length) { return h("div", { "class": "empty" }, state("good", "Nada pede ação aqui.")); }
    return h("ul", { "class": "todo" }, items.map(function (item) {
      var level = LEVEL[item.severity], key = item.area + item.title, target = item.target;
      var box = h("details", { open: opened[key] }, h("summary", { "data-key": key },
        h("div", null, h("h3", null, state(level[0], level[1]), " ", item.title), item.plain && h("p", { "class": "soft" }, item.plain)),
        h("div", { "class": "who" }, h("b", null, item.owner || "definir dono"), item.area + (item.since ? ", " + ago(item.since) : "")), h("span", { "class": "turn" }, symbol("down"))),
      h("div", { "class": "body" }, item.detail && item.detail !== item.plain && h("div", null, h("h4", null, "Detalhe técnico"), h("p", null, item.detail)),
        item.action && h("div", null, h("h4", null, "Como resolver"), action(item.action)),
        target && h("p", null, h("a", { href: "#/" + (target.kind === "entity" ? "dado" : "pipeline") + "/" + encodeURIComponent(target.id) }, "Abrir " + target.id))));
      box.addEventListener("toggle", function () { opened[key] = box.open; });
      return h("li", { "class": level[0] }, box);
    }));
  }
  function findingTable(items, empty) {
    return table([["Gravidade"], ["Código"], ["Achado", "wrap"], ["Onde"], ["Como corrigir", "wrap"], ["Origem"]], items.map(function (f) {
      var where = f.entity ? [entityLink(f.entity), f.column ? "." + f.column : ""] : f.pipeline ? pipelineLink(f.pipeline) : "projeto";
      return [f.severity === "error" ? state("bad", "Erro") : state("warn", "Aviso"), h("code", { "class": "keep" }, f.code), f.message, [where, f.file && h("div", { "class": "small soft" }, f.file + (f.line ? ":" + f.line : ""))], f.fix || "–", f.source];
    }), empty);
  }

  // --- telas ---------------------------------------------------------------------------------------
  function problemBars(view, items) {
    var areas = unique(["Execuções", "Qualidade", "Atualização", "Privacidade", "Conformidade"].concat(items.map(groupOf)));
    return bars("Problemas por área", areas.map(function (a) {
      var own = items.filter(function (i) { return groupOf(i) === a; }), n = ["critical", "warning", "info"].map(function (k) { return own.filter(function (i) { return i.severity === k; }).length; });
      return { key: a, label: a, open: true, value: own.length ? number(own.length) : state("good", "ok"), parts: [[n[0], COLOR.bad], [n[1], COLOR.warn], [n[2], COLOR.none]], tip: a + "\n" + many(n[0], "crítico") + ", " + number(n[1]) + " de atenção, " + many(n[2], "aviso") };
    }), view, "area");
  }
  function dateColumns(items, days, height, view, run) {
    return columns("Execuções por data do dado", days.map(function (d) {
      var runs = items.map(function (p) { return valid(p, d); }).filter(Boolean), ok = runs.filter(function (r) { return r.ok; }).length;
      return { key: d, label: day(d).slice(0, 5), name: "Dado de " + day(d), parts: runs.length ? [[ok, COLOR.series], [runs.length - ok, COLOR.bad]] : [], tip: day(d) + "\n" + (runs.length ? many(ok, "pipeline concluído", "pipelines concluídos") + ", " + number(runs.length - ok) + " com falha" : "sem execução") };
    }), height, view, "date", run);
  }
  function scoreLines(items, days, focus, height, pick) {
    var all = items.map(function (e) { var points = {}; e.quality_history.forEach(function (p) { if (p.score !== null) { points[p.date] = p.score; } }); return { key: e.id, name: e.id, points: points }; });
    return lines("Nota de qualidade por data", days, all, height, { focus: focus, mean: "Média", pick: pick, high: 100, low: function (v) { return v >= 100 ? 90 : Math.max(0, Math.floor((v - 2) / 10) * 10); }, format: function (v) { return number(v, 1); } });
  }
  function overview() {
    var view = "inicio", items = attention(), mine = entities(), flows = pipelines(), days = daysOf(flows), critical = items.filter(function (i) { return i.severity === "critical"; }).length, warning = items.filter(function (i) { return i.severity === "warning"; }).length;
    var title = critical ? many(critical, "problema crítico pede ação", "problemas críticos pedem ação") : warning ? "Nada crítico, e " + many(warning, "ponto pede atenção", "pontos pedem atenção") : "Está tudo em ordem";
    var good = mine.filter(function (e) { return health(e) === "good"; }).length, score = average(mine.map(function (e) { return scoreOf(e); })), mean = {};
    days.forEach(function (d) { mean[d] = average(mine.map(function (e) { var p = e.quality_history.filter(function (q) { return q.date === d; })[0]; return p ? p.score : null; })); });
    var found = items.filter(function (i) { return passes(view, i, { area: function (x, v) { return groupOf(x) === v; }, severity: function (x, v) { return x.severity === v; } }); });
    var levels = ["critical", "warning", "info"].map(function (k) { return [k, LEVEL[k][1] + " " + items.filter(function (i) { return i.severity === k; }).length]; });
    var now = chosen(view).severity, pickLevel = h("div", { "class": "seg", role: "group", "aria-label": "Gravidade" }, levels.map(function (l) {
      return press(h("button", { type: "button", "aria-pressed": String(!!now && now.value === l[0]), "data-key": "severity:" + l[0] }, l[1]), function () { toggle(view, "severity", l[0], LEVEL[l[0]][1]); });
    }));
    return [top(title, many(mine.length, "entidade") + " e " + many(flows.length, "pipeline") + (scope.domain ? " no domínio " + scope.domain : " em " + many(DATA.domains.length, "domínio")) + (scope.cloud ? ", em " + scope.cloud : "") + ".", "domain days"),
      panel(card("mid w4", "Situação das entidades", "Clique numa fatia para ver quais são", donut("Situação das entidades", healthParts(mine), good + "/" + mine.length, "em ordem", null, "health", function (p) { go("catalogo", "health", p.key, p.label); })),
        card("w8", "Onde estão os problemas", "Clique numa área para filtrar a lista", [problemBars(view, items), legend([["Crítico", COLOR.bad], ["Atenção", COLOR.warn], ["Aviso", COLOR.none]])], pickLevel),
        card("w8", "Governança por área do DAMA-DMBOK", "Quantos indicadores estão na meta. Clique para ver quais", [areaBars(indicators(), null, function (r) { go("governanca", "area", r.key, r.name); }), gradeLegend()], h("a", { href: "#/governanca" }, "Abrir")),
        h("div", { "class": "side w4" }, card("", "Nota média de qualidade", "Meta " + number(DATA.indicators.score[0]) + ", tolerância " + number(DATA.indicators.score[1]), [h("p", { "class": "big g-" + scoreGrade(score) }, number(score, 1), h("small", null, "de 100")), lines("Nota média por data", days, [{ key: "media", name: "Nota média", points: mean }], 190, { high: 100, low: function (v) { return v >= 100 ? 90 : Math.max(0, Math.floor((v - 2) / 10) * 10); }, format: function (v) { return number(v, 1); } })], h("a", { href: "#/qualidade" }, "Abrir")),
          card("", "Validade das medições", "Depois do traço, a medição está velha", proofBars(true))),
        card("w8", "Execuções por data do dado", "Clique num dia para abrir as execuções dele", [dateColumns(flows, days, 210, null, function (g) { go("execucoes", "date", g.key, g.name); }), legend([["Concluída", COLOR.series], ["Falha por refazer", COLOR.bad]])]),
        card("w4", "Idade do dado contra o prazo", "O traço forte é o limite de atraso", freshBars(mine))),
      below(view, "O que fazer agora", todo(found))];
  }
  // Os indicadores recalculados para o domínio e a nuvem escolhidos: o servidor manda quem passou e quem não passou.
  function indicators(domain) {
    function mine(id) { var x = entity(id) || pipeline(id); return !!x && inScope(x) && (domain === undefined || byDomain(x) === domain); }
    return DATA.indicators.items.map(function (i) {
      var ok = i.ok.filter(mine), bad = i.bad.filter(mine), value = ok.length + bad.length ? 100 * ok.length / (ok.length + bad.length) : null;
      return { id: i.id, area: i.area, title: i.title, how: i.how, unit: i.unit, target: i.target, tolerance: i.tolerance, ok: ok, bad: bad, value: value, level: grade(value, i.target, i.tolerance) };
    });
  }
  var GRADES = [["good", "Na meta"], ["warn", "Na tolerância"], ["bad", "Abaixo da tolerância"], ["none", "Sem medição"]];
  function gradeName(kind) { return GRADES.filter(function (g) { return g[0] === kind; })[0][1]; }
  function gradeLegend() { return legend(GRADES.map(function (g) { return [g[1], COLOR[g[0]]]; })); }
  function areaBars(items, view, run) {
    return bars("Indicadores por área", DATA.indicators.areas.map(function (a) {
      var own = items.filter(function (i) { return i.area === a.id; }), n = GRADES.map(function (g) { return own.filter(function (i) { return i.level === g[0]; }).length; });
      return { key: a.id, label: a.name, name: a.name, never: !!a.why, open: !a.why, value: a.why ? h("span", { "class": "soft plain" }, "não medida") : n[0] + " de " + own.length, max: 3, parts: GRADES.map(function (g, k) { return [n[k], COLOR[g[0]]]; }),
        tip: a.name + "\n" + (a.why ? "Fora da medição: " + a.why : own.map(function (i) { return i.title + ": " + (i.value === null ? "sem medição" : number(i.value) + "%"); }).join("\n")) };
    }), view, "area", run, true);
  }
  function governancePage() {
    var view = "governanca", items = indicators(), measured = items.filter(function (i) { return i.level !== "none"; }), good = items.filter(function (i) { return i.level === "good"; }).length;
    var domains = unique(entities().map(byDomain)).sort(), cells = {};
    domains.forEach(function (d) { cells[d] = {}; indicators(d).forEach(function (i) { cells[d][i.id] = i; }); });
    var areas = {}, tests = { area: function (i, v) { return i.area === v; }, level: function (i, v) { return i.level === v; }, indicator: function (i, v) { return i.id === v; } };
    DATA.indicators.areas.forEach(function (a) { areas[a.id] = a.name; });
    function box(i, d) {
      var text = i.title + (d ? ", " + d : "") + "\n" + (i.value === null ? "Não se aplica ou sem medição" : number(i.ok.length) + " de " + number(i.ok.length + i.bad.length) + " " + (i.unit === "pipeline" ? "pipelines" : "entidades")) + "\nMeta " + number(i.target) + "%, tolerância " + number(i.tolerance) + "%";
      var on = has(view, "indicator", i.id) && (d ? scope.domain === d : true);
      return hint(press(tint(h("button", { type: "button", "class": "cell" + (dim(view, "indicator", i.id) ? " dim" : ""), "aria-pressed": String(on), "aria-label": text.replace(/\n/g, ", "), "data-key": "ind:" + i.id + (d || "") }, i.value === null ? "–" : number(i.value) + "%"), i.level), function () { toggle(view, "indicator", i.id, i.title, "ind:" + i.id + (d || "")); }), text);
    }
    var found = items.filter(function (i) { return passes(view, i, tests); });
    return [top("Governança", good + " de " + many(measured.length, "indicador medido", "indicadores medidos") + " na meta. As áreas são as do DAMA-DMBOK 2; as metas são do projeto.", "domain"),
      panel(card("mid w4", "Indicadores", "Clique para filtrar tudo", donut("Indicadores por situação", GRADES.map(function (g) { return { key: g[0], label: g[1], color: COLOR[g[0]], value: items.filter(function (i) { return i.level === g[0]; }).length }; }), good + "/" + items.length, "na meta", view, "level")),
        card("w8", "Áreas do DAMA-DMBOK", "Um bloco por indicador. As riscadas o projeto não tem como provar", [areaBars(items, view), gradeLegend()]),
        card("", "Cada indicador por domínio", "A cor compara com a meta de cada linha", h("div", { "class": "heat" }, h("table", null, h("thead", null, h("tr", null, h("th", { scope: "col" }, "Indicador"), h("th", { scope: "col" }, "Meta"), h("th", { scope: "col" }, "Total"), domains.map(function (d) { return h("th", { scope: "col" }, d); }))),
          h("tbody", null, items.filter(function (i) { return passes(view, i, { area: tests.area, level: tests.level }); }).map(function (i) { return h("tr", null, h("th", { scope: "row" }, i.title, h("div", { "class": "soft plain" }, areas[i.area])), h("td", { "class": "goal" }, number(i.target) + "%"), h("td", null, box(i)), domains.map(function (d) { return h("td", null, box(cells[d][i.id], d)); })); })))))),
      below(view, "O que falta em cada indicador", table([["Indicador", "name"], ["Situação"], ["Resultado", "num"], ["Meta", "num"], ["Tolerância", "num"], ["O que conta", "wrap"], ["Falta em", "wrap"]], found.map(function (i) {
        return [[i.title, h("div", { "class": "small soft plain" }, areas[i.area])], state(i.level, gradeName(i.level)), i.value === null ? "–" : number(i.value) + "%", number(i.target) + "%", number(i.tolerance) + "%", capital(i.how), i.bad.length ? [list(i.bad.slice(0, 12), nodeLink), i.bad.length > 12 ? " e mais " + (i.bad.length - 12) : ""] : i.value === null ? "–" : "nada"];
      }), "Nenhum indicador com este filtro."))];
  }
  function environmentsPage() {
    var view = "ambientes", names = Object.keys(PAGE), rows = names.map(function (name) {
      return within(name, function () {
        var flows = pipelines(), mine = entities(), days = daysOf(flows), runs = runsOf(flows).filter(function (r) { return !r.date || !days.length || r.date >= days[0]; }), done = runs.filter(function (r) { return r.ok || r.redone; }).length, points = {};
        var late = mine.filter(function (e) { return e.freshness && e.freshness.status !== "none"; }), seen = mine.filter(function (e) { return e.cloud; }), items = indicators(), known = items.filter(function (i) { return i.level !== "none"; });
        days.forEach(function (d) { points[d] = average(mine.map(function (e) { var p = e.quality_history.filter(function (q) { return q.date === d; })[0]; return p ? p.score : null; })); });
        function of(id) { return DATA.indicators.items.filter(function (i) { return i.id === id; })[0]; }
        function share(part, whole) { return whole ? 100 * part / whole : null; }
        var critical = attention().filter(function (i) { return i.severity === "critical"; }).length, score = average(mine.map(function (e) { return scoreOf(e); })), fresh = share(late.filter(function (e) { return e.freshness.status === "ok"; }).length, late.length), same = share(seen.filter(function (e) { return e.cloud === "conforme"; }).length, seen.length), ran = share(done, runs.length);
        function cell(value, kind, text) { return { text: value, kind: kind, tip: text }; }
        return { name: name, meta: DATA.meta, points: points, mine: mine, days: days, proofs: DATA.evidence, cells: [
          cell(number(critical), critical ? "bad" : "good", "Problemas críticos abertos. A meta é zero"),
          cell(ran === null ? "–" : number(ran) + "%", grade(ran, of("carga").target, of("carga").tolerance), "Execuções concluídas ou já refeitas no período"),
          cell(number(score, 1), scoreGrade(score), "Nota média de qualidade"),
          cell(fresh === null ? "–" : number(fresh) + "%", grade(fresh, of("prazo").target, of("prazo").tolerance), "Entidades dentro do prazo de atualização"),
          cell(same === null ? "–" : number(same) + "%", grade(same, of("nuvem").target, of("nuvem").tolerance), "Entidades auditadas em que a nuvem é igual ao código"),
          cell(items.filter(function (i) { return i.level === "good"; }).length + "/" + known.length, known.some(function (i) { return i.level === "bad"; }) ? "bad" : known.some(function (i) { return i.level === "warn"; }) ? "warn" : "good", "Indicadores de governança na meta")] };
      });
    });
    var heads = ["Críticos", "Execuções", "Qualidade", "No prazo", "Nuvem conforme", "Governança"], clouds = unique(DATA.entities.map(function (e) { return e.home; })).sort(), allDays = unique(rows.reduce(function (all, r) { return all.concat(r.days); }, [])).sort().slice(-scope.days);
    var found = DATA.entities.filter(function (e) { return (!scope.domain || e.domain === scope.domain) && passes(view, e, { cloud: function (x, v) { return x.home === v; }, health: function (x, v) { return health(x) === v; } }); });
    return [top("Ambientes e nuvens", many(names.length, "ambiente") + " e " + many(unique([].concat.apply([], names.map(function (n) { return PAGE[n].entities.map(function (e) { return e.home; }); }))).length, "nuvem", "nuvens") + ". As cores comparam com as metas do projeto.", "domain days"),
      panel(card("", "Os ambientes lado a lado", names.length > 1 ? "Clique num ambiente para a página inteira mostrar só ele" : "Para comparar ambientes, publique cada um: a aba Como o dado chega diz como", h("div", { "class": "heat wide" }, h("table", null, h("thead", null, h("tr", null, h("th", { scope: "col" }, "Ambiente"), heads.map(function (t) { return h("th", { scope: "col" }, t); }))),
          h("tbody", null, rows.map(function (r) {
            function open() { enter(r.name); redraw("env:" + r.name); }
            return h("tr", null, h("th", { scope: "row" }, press(h("button", { type: "button", "class": "pick", "aria-pressed": String(r.name === scope.env), "data-key": "env:" + r.name }, r.name), open)), r.cells.map(function (c, k) { return h("td", null, hint(tint(press(h("button", { type: "button", "class": "cell tall", "aria-label": r.name + ", " + heads[k] + ": " + c.text }, c.text), open), c.kind), r.name + "\n" + c.tip)); }));
          }))))),
        card("w6", "Situação por nuvem", "Em " + scope.env + ". Clique para filtrar a lista", [bars("Situação por nuvem", clouds.map(function (c) { var own = DATA.entities.filter(function (e) { return e.home === c && (!scope.domain || e.domain === scope.domain); }); return { key: c, label: c, open: true, value: many(own.length, "entidade"), parts: healthParts(own).map(function (p) { return [p.value, p.color]; }), tip: c + "\n" + healthParts(own).map(function (p) { return p.label + ": " + p.value; }).join("\n") }; }), view, "cloud"), legend(HEALTH.map(function (x) { return [x[1], COLOR[x[0]]]; }))]),
        card("mid w6", "Qualidade em cada ambiente", "Nota média por data. Em destaque, " + scope.env, lines("Nota média por ambiente", allDays, rows.map(function (r) { return { key: r.name, name: r.name, points: r.points }; }), 230, { focus: scope.env, pick: function (x) { enter(x.key); redraw(); }, high: 100, low: function (v) { return v >= 100 ? 90 : Math.max(0, Math.floor((v - 2) / 10) * 10); }, format: function (v) { return number(v, 1); } }))),
      below(view, "Detalhe", tabs(view, [["Ambientes", names.length, function () {
        return table([["Ambiente"], ["Chegou"], ["Versão do código"], ["Nuvens"], ["Medições"]], rows.map(function (r) {
          return [r.name, r.meta.published_at ? [ago(r.meta.published_at), h("div", { "class": "small soft" }, moment(r.meta.published_at))] : "medido neste computador", r.meta.published_commit ? [h("code", null, r.meta.published_commit), r.meta.git_commit && r.meta.published_commit !== r.meta.git_commit && h("div", null, state("warn", "diferente deste código"))] : "–", unique(r.mine.map(function (e) { return e.home; })).join(", "), h("div", { "class": "states" }, r.proofs.map(function (p) { return state(p.state === "em dia" ? "good" : p.state === "velha" ? "warn" : "none", p.title + ", " + ago(p.at)); }))];
        }), "Nenhum ambiente.");
      }], ["Entidades de " + scope.env, found.length, function () {
        return searchable(view, found, "entidade", function (e) { return e.id; }, function (items) { return table([["Entidade"], ["Nuvem"], ["Onde fica"], ["Situação"]], items.map(function (e) { return [entityLink(e.id), e.home, h("code", null, (e.storage || {}).container), healthCell(e)]; }), "Nenhuma entidade com este filtro."); });
      }], ["Como o dado chega", null, function () {
        return h("ol", { "class": "how" }, h("li", null, h("b", null, "Cada ambiente mede e publica. "), "No job, depois das cargas, com a identidade daquele ambiente:", action("daedaluspy monitor --collect --publish --env prod")), h("li", null, h("b", null, "O monitor lê todos. "), "Quem acompanha só precisa de leitura no lugar cadastrado em ", h("a", { href: "#/fonte" }, "Fonte"), "."), h("li", null, h("b", null, "Só saem resultados. "), "Contagens, donos, nomes de coluna e mensagens de erro sem dado pessoal. Linha de dado nunca sai do ambiente."));
      }]]))];
  }
  function runsPage() {
    var view = "execucoes", flows = pipelines(), days = daysOf(flows), mode = choice(view, "Mostrar", [["situação", "Situação"], ["linhas", "Linhas"], ["duração", "Duração"]]), trend = choice(view, "Medida", [["linhas", "Linhas"], ["duração", "Duração"]]);
    var runs = runsOf(flows).filter(function (r) { return !days.length || !r.date || r.date >= days[0]; }), kinds = { ok: 0, redone: 0, open: 0 }, one = chosen(view).pipeline;
    var tests = { pipeline: function (r, v) { return r.pipeline === v; }, date: function (r, v) { return r.date === v; }, kind: function (r, v) { return runKind(r) === v; } };
    runs.filter(function (r) { return passes(view, r, { pipeline: tests.pipeline, date: tests.date }); }).forEach(function (r) { kinds[runKind(r)] += 1; });
    var series = flows.map(function (p) { var points = {}, broken = {}; days.forEach(function (d) { var r = valid(p, d); if (r && r.ok) { points[d] = trend.value === "linhas" ? r.rows : r.duration_s; } else if (r) { broken[d] = true; } }); return { key: p.id, name: p.id, points: points, broken: broken }; });
    function volume(x) { return sum(Object.keys(x.points), function (d) { return x.points[d] || 0; }); }
    var lead = one ? one.value : series.length ? series.slice().sort(function (a, b) { return volume(b) - volume(a); })[0].key : undefined;
    var open = DATA.open_failures.filter(function (r) { return flows.some(function (p) { return p.id === r.pipeline; }); }).length, total = kinds.ok + kinds.redone + kinds.open;
    return [top("Execuções", open ? many(open, "data falhou e ainda não foi refeita", "datas falharam e ainda não foram refeitas") + "." : "Nenhuma falha em aberto.", "domain days"),
      panel(card("", "Cada pipeline por data do dado", "Clique num quadro, num dia ou num pipeline para filtrar tudo abaixo", heat(view, flows, days, mode.value), mode.control),
        card("mid w8", trend.value === "linhas" ? "Linhas gravadas por data" : "Duração por data, em segundos", (one ? one.label : "Em destaque, " + lead + ". Clique em outra linha para trocar") + ". A linha para onde a execução falhou", lines("Medida por data", days, series, 260, { focus: lead, pick: function (x) { toggle(view, "pipeline", x.key); }, format: function (v) { return trend.value === "linhas" ? many(v, "linha") : seconds(v); } }), trend.control),
        card("w4", "Resultado das execuções", "Clique para filtrar a lista", donut("Resultado das execuções", [{ key: "ok", label: "Concluídas", value: kinds.ok, color: COLOR.series }, { key: "redone", label: "Falhas já refeitas", value: kinds.redone, color: COLOR.none }, { key: "open", label: "Falhas em aberto", value: kinds.open, color: COLOR.bad }], percent(kinds.ok, total), "concluídas", view, "kind"))),
      below(view, "Histórico", searchable(view, runs.filter(function (r) { return passes(view, r, tests); }), "pipeline ou erro", function (r) { return r.pipeline + " " + (r.error || ""); }, function (found) { return runTable(found, true); }))];
  }
  function qualityPage() {
    var view = "qualidade", mine = entities(), one = chosen(view).entity, dimension = chosen(view).dimension, focus = one && entity(one.value), values = {};
    var days = calendar(mine.reduce(function (all, e) { return all.concat(e.quality_history.map(function (p) { return p.date; })); }, []));
    DIMENSIONS.forEach(function (d) { values[d] = focus ? scoreOf(focus, d) : average(mine.map(function (e) { return scoreOf(e, d); })); });
    var score = focus ? scoreOf(focus) : average(mine.map(function (e) { return scoreOf(e); })), measured = mine.filter(function (e) { return scoreOf(e) !== null; });
    var ranked = mine.map(function (e) { return [e, scoreOf(e, dimension && dimension.value)]; }).sort(function (a, b) { return (a[1] === null || a[1] === undefined ? 999 : a[1]) - (b[1] === null || b[1] === undefined ? 999 : b[1]) || a[0].id.localeCompare(b[0].id); });
    var found = ranked.map(function (r) { return r[0]; }).filter(function (e) { return passes(view, e, { entity: function (x, v) { return x.id === v; }, dimension: function (x, v) { var s1 = scoreOf(x, v); return s1 !== null && s1 !== undefined; } }); });
    return [top("Qualidade e atualização", measured.length + " de " + many(mine.length, "entidade") + (measured.length === 1 ? " medida." : " medidas."), "domain days"),
      panel(card("mid w5", focus ? focus.id : "Nota por dimensão", "Clique numa dimensão para comparar as entidades", rings(values, number(score, 1), null, view)),
        card("w7", dimension ? "Entidades em " + dimension.label.toLowerCase() : "Nota de cada entidade", "Da pior para a melhor. O traço é a meta, " + number(DATA.indicators.score[0]), bars("Nota por entidade", ranked.map(function (r) {
          var none = r[1] === null || r[1] === undefined, st = qualityState(r[0]);
          return { key: r[0].id, label: r[0].id, never: none, value: none ? "–" : number(r[1], 1), max: 100, parts: [[none ? 0 : r[1], COLOR[st[0] === "bad" ? "bad" : scoreGrade(r[1])]]], ticks: [[DATA.indicators.score[0] / 100, ""]], tip: r[0].id + "\n" + st[1] + (none ? "" : ", nota " + number(r[1], 1)) + ((r[0].quality || {}).failing || []).map(function (f) { return "\n" + f; }).join("") };
        }), view, "entity")),
        card("w7", "Nota ao longo do tempo", focus ? focus.id : "Em destaque, a média. Passe o mouse e clique numa linha para destacar a entidade", scoreLines(mine, days, one && one.value, 330, function (x) { toggle(view, "entity", x.key); })),
        card("w5", "Idade do dado contra o prazo", "O traço forte é o limite de atraso", freshBars(mine, view))),
      below(view, "Detalhe por entidade", tabs(view, [["Qualidade", found.length, function () {
        return table([["Entidade"], ["Situação"], ["Nota", "num"], ["O que falhou", "wrap"], ["Linhas", "num"], ["Dado de"]], found.map(function (e) { var q = e.quality || { failing: [] }; return [entityLink(e.id), show(qualityState(e)), number(scoreOf(e), 1), q.failing.length ? q.failing.map(function (f) { return h("div", null, f); }) : "–", number(q.rows), day(q.date_reference)]; }), "Nenhuma entidade com este filtro.");
      }], ["Atualização", found.length, function () {
        return table([["Entidade"], ["Situação"], ["Última partição"], ["Gravada"], ["Idade", "num"], ["Aviso depois de", "num"], ["Atrasada depois de", "num"]], found.map(function (e) { var f = e.freshness || {}; return [entityLink(e.id), show(freshState(e)), day(f.partition), moment(f.written_at), hours(f.age_hours), hours(f.warn_after_hours), hours(f.error_after_hours)]; }), "Nenhuma entidade com este filtro.");
      }]]))];
  }
  function tileMap(items, mode, view) {
    var groups = {};
    items.forEach(function (e) { (groups[byDomain(e)] = groups[byDomain(e)] || []).push(e); });
    return h("div", { "class": "map" + (items.length > 12 ? " rows" : "") }, Object.keys(groups).sort().map(function (name) {
      var own = groups[name], box = h("div", null, h("h3", null, name, " ", h("span", null, many(own.length, "entidade"))), h("div", { "class": "tiles" + (items.length > 60 ? " many" : "") }, own.map(function (e) {
        var kind = health(e), strong = mode === "camada" ? { raw: 18, clear: 55, model: 100 }[e.tier] || 18 : e.personal ? 100 : 10;
        var note = mode === "situação" ? (troubles(e)[0] || [0, healthName(kind)])[1] : mode === "camada" ? tier(e) : e.personal ? many(e.personal, "coluna pessoal", "colunas pessoais") : "sem dado pessoal";
        var node = h("a", { "class": "tile" + (dim(view, "health", kind) || dim(view, "tier", e.tier) ? " dim" : ""), href: "#/dado/" + encodeURIComponent(e.id) }, h("span", null, e.id), h("small", null, note));
        if (mode === "situação") { tint(node, kind); }
        else { node.style.background = "color-mix(in srgb, var(--series) " + strong + "%, var(--card))"; node.style.color = strong >= 55 ? "var(--on-series)" : "var(--ink)"; }
        return hint(node, e.id + "\n" + e.description + "\n" + (e.owner || "sem dono") + "\n" + (troubles(e).map(function (t) { return t[1]; }).join(", ") || healthName(kind)));
      })));
      box.style.flexGrow = own.length;
      return box;
    }));
  }
  function catalogPage() {
    var view = "catalogo", mine = entities(), mode = choice(view, "Colorir por", [["situação", "Situação"], ["pessoal", "Dado pessoal"], ["camada", "Camada"]]), good = mine.filter(function (e) { return health(e) === "good"; }).length;
    var tiers = unique(mine.map(function (e) { return e.tier; }));
    var found = mine.filter(function (e) { return passes(view, e, { health: function (x, v) { return health(x) === v; }, tier: function (x, v) { return x.tier === v; } }); });
    return [top("Catálogo", "O que existe, de quem é e como está.", "domain"),
      panel(card("lead w8", "Mapa dos dados", "Um bloco por entidade, agrupado por domínio. Clique para abrir", tileMap(mine, mode.value, view), mode.control),
        h("div", { "class": "side w4" }, card("mid", "Situação", "Clique para filtrar o mapa e a lista", donut("Situação das entidades", healthParts(mine), good + "/" + mine.length, "em ordem", view, "health")),
        card("", "Entidades por camada", null, bars("Entidades por camada", tiers.map(function (t) { var n = mine.filter(function (e) { return e.tier === t; }).length; return { key: t, label: tier({ tier: t }), value: number(n), open: true, parts: [[n, COLOR.series]], tip: tier({ tier: t }) + "\n" + many(n, "entidade") }; }), view, "tier")))),
      below(view, "Lista", tabs(view, [["Entidades", found.length, function () {
        return searchable(view, found, "entidade, coluna, termo ou descrição", function (e) { return [e.id, e.description, e.owner].concat(e.columns.map(function (c) { return [c.name, c.term, c.description].join(" "); })).join(" "); }, function (items) {
          return table([["Entidade"], ["Situação"], ["Dono"], ["Camada"], ["Colunas", "num"], ["Dado pessoal"]], items.map(function (e) { return [[entityLink(e.id), h("div", { "class": "detail soft small" }, e.description)], healthCell(e), [e.owner || state("warn", "definir"), h("div", { "class": "small soft" }, byDomain(e))], tier(e), number(e.columns.length), e.personal ? many(e.personal, "coluna") : "–"]; }), "Nenhuma entidade com este filtro.");
        });
      }], ["Glossário de negócio", DATA.glossary.length, function () {
        return searchable("glossario", DATA.glossary, "termo ou definição", function (t) { return t.name + " " + t.definition; }, function (items) {
          return table([["Termo"], ["Definição", "wrap"], ["Dono"], ["Usado em"]], items.map(function (t) { return [t.name, t.definition, t.owner_role || "–", list(t.usages, function (u) { return [entityLink(u.entity), u.column ? "." + u.column : ""]; })]; }), "Nenhum termo com este filtro.");
        });
      }]]))];
  }
  function neighbours(ids) { return { nodes: DATA.nodes.filter(function (n) { return ids[n.id]; }), edges: DATA.edges.filter(function (e) { return ids[e.source] && ids[e.target]; }) }; }
  function lineagePage() {
    var view = "linhagem", ids = {}, one = chosen(view).node;
    DATA.nodes.forEach(function (n) { if (!scoped() || belongs(n.id)) { ids[n.id] = true; } });
    if (scoped()) { DATA.edges.forEach(function (e) { if (belongs(e.source) || belongs(e.target)) { ids[e.source] = ids[e.target] = true; } }); }
    var part = neighbours(ids), on = one && ids[one.value] ? reach(one.value, part.edges) : null, e = one && entity(one.value), p = one && pipeline(one.value);
    var found = part.edges.filter(function (x) { return !on || (on[x.source] && on[x.target]); });
    return [top("Linhagem", "Passe o mouse para ver o caminho de um dado. Clique para fixar. A borda vermelha marca um problema crítico.", "domain"),
      panel(card("mid", "De onde vem e para onde vai", many(part.nodes.length, "nó", "nós") + " e " + many(part.edges.length, "ligação", "ligações"), [part.nodes.length > 200 ? nothing("São " + part.nodes.length + " nós. Escolha um domínio para desenhar.") : graph(part.nodes, part.edges, on && one.value, function (id) { toggle(view, "node", id, id, "node:" + id); }),
        on && h("div", { "class": "about" }, h("strong", null, one.value), h("span", { "class": "soft" }, (e || p || {}).description), e && healthCell(e), (e || p) && h("a", { "class": "btn", href: "#/" + (e ? "dado/" : "pipeline/") + encodeURIComponent(one.value) }, "Abrir"))])),
      below(view, "Ligações", table([["De"], ["Para"]], found.map(function (x) { return [nodeLink(x.source), nodeLink(x.target)]; }), "Nenhuma ligação."))];
  }
  function deadlines(items) {
    items = items.filter(function (i) { return i.discovered_at; }).slice(0, 6);
    if (!items.length) { return nothing("Nenhum incidente registrado."); }
    var now = Date.now(), times = items.reduce(function (all, i) { return all.concat(+new Date(i.discovered_at), i.deadlines.filter(function (d) { return d.ate; }).map(function (d) { return +new Date(d.ate); })); }, [now]).filter(function (t) { return !isNaN(t); });
    var from = Math.min.apply(null, times), to = Math.max.apply(null, times), span = Math.max(to - from, 36e5);
    return [plot(42 + items.length * 62, function (W, H) {
      function X(t) { return 10 + (W - 20) * (t - from) / span; }
      var svg = s("svg", { width: W, height: H, role: "group", "aria-label": "Prazos dos incidentes" });
      items.forEach(function (i, n) {
        var y = 46 + n * 62, start = +new Date(i.discovered_at), late = i.deadlines.some(function (d) { return !d.feito && d.ate && +new Date(d.ate) < now; }), end = i.deadlines.reduce(function (m, d) { return d.ate ? Math.max(m, +new Date(d.ate)) : m; }, start);
        put(svg, [s("text", { "class": "strong", x: 10, y: y - 18 }, i.id), s("line", { x1: X(start), x2: X(end), y1: y, y2: y, stroke: "var(--series)", "stroke-width": 8 }), late && end < now && s("line", { x1: X(end), x2: X(now), y1: y, y2: y, stroke: "var(--bad)", "stroke-width": 8 }), hint(s("circle", { cx: X(start), cy: y, r: 8, fill: "var(--series)", stroke: "var(--card)", "stroke-width": 2, tabindex: 0, role: "img", "aria-label": "Ciência do incidente em " + moment(i.discovered_at) }), "Ciência do incidente\n" + moment(i.discovered_at))]);
        i.deadlines.forEach(function (d) {
          if (!d.ate) { return; }
          var color = d.feito ? "var(--good)" : +new Date(d.ate) < now ? "var(--bad)" : "var(--warn)", text = d.lei + ": comunicar " + unique(i.deadlines.filter(function (o) { return o.ate === d.ate; }).map(function (o) { return o.para; })).join(" e ") + "\nAté " + moment(d.ate) + (d.feito ? ", feito" : ", sem registro");
          put(svg, [hint(s("rect", { x: X(+new Date(d.ate)) - 8, y: y - 8, width: 16, height: 16, transform: "rotate(45 " + X(+new Date(d.ate)) + " " + y + ")", fill: color, stroke: "var(--card)", "stroke-width": 2, tabindex: 0, role: "img", "aria-label": text.replace("\n", ", ") }), text)]);
        });
      });
      put(svg, [s("line", { x1: X(now), x2: X(now), y1: 8, y2: H - 18, stroke: "var(--ink)", "stroke-dasharray": "3 3" }), s("text", { "class": "strong", x: X(now) - 6, y: 16, "text-anchor": "end" }, "agora"), s("text", { x: 10, y: H - 4 }, day(iso(new Date(from)))), s("text", { x: W - 10, y: H - 4, "text-anchor": "end" }, day(iso(new Date(to))))]);
      return svg;
    }), legend([["Ciência", "var(--series)"], ["Prazo cumprido", COLOR.good], ["Prazo vencido", COLOR.bad]])];
  }
  function personalMatrix(view, items) {
    var kinds = unique(items.reduce(function (all, e) { return all.concat(e.treatment.categorias); }, [])).sort();
    if (!kinds.length) { return nothing("Nenhuma coluna pessoal declarada."); }
    return h("div", { "class": "heat" + (items.length > 6 ? " dense" : "") }, h("table", null, h("thead", null, h("tr", null, h("th", { scope: "col" }, "Entidade"), kinds.map(function (k) { return h("th", { scope: "col" }, press(h("button", { type: "button", "class": "pick", "aria-pressed": String(has(view, "category", k)), "data-key": "category:" + k, title: k }, k.split(" (")[0]), function () { toggle(view, "category", k, k.split(" (")[0]); })); }))),
      h("tbody", null, items.map(function (e) {
        return h("tr", null, h("th", { scope: "row" }, press(h("button", { type: "button", "class": "pick", "aria-pressed": String(has(view, "entity", e.id)), "data-key": "entity:" + e.id }, e.id), function () { toggle(view, "entity", e.id); })), kinds.map(function (k) {
          var yes = e.treatment.categorias.indexOf(k) >= 0, alert = e.treatment.sensiveis.length > 0, faded = dim(view, "entity", e.id) || dim(view, "category", k), dot = yes && h("span", { "class": "dot" + (alert ? " alert" : "") });
          if (dot) { dot.style.width = dot.style.height = "28px"; put(dot, [icon("good")]); }
          var text = e.id + "\n" + k + "\n" + (yes ? "Colunas pessoais da entidade: " + e.treatment.colunas.join(", ") : "não tem");
          return h("td", null, hint(h("span", { "class": "cell bubble" + (faded ? " dim" : ""), role: "img", "aria-label": text.replace(/\n/g, ", ") }, dot), text));
        }));
      }))));
  }
  function privacyPage() {
    var view = "privacidade", p = DATA.privacy, treated = entities().filter(function (e) { return e.treatment; }), r = DATA.retention, plans = r.plans.filter(function (i) { return !scoped() || belongs(i.entity); });
    var bases = unique(treated.reduce(function (all, e) { return all.concat(e.treatment.bases); }, [])), late = p.incidents.filter(function (i) { return i.state === "prazo vencido"; }).length;
    function count(rows) { return rows.length; }
    var found = treated.filter(function (e) { return passes(view, e, { entity: function (x, v) { return x.id === v; }, category: function (x, v) { return x.treatment.categorias.indexOf(v) >= 0; }, base: function (x, v) { return x.treatment.bases.indexOf(v) >= 0; } }); });
    return [top("Privacidade", (late ? many(late, "incidente com prazo vencido", "incidentes com prazo vencido") + ". " : "") + (DATA.meta.laws.length ? "Leis da empresa: " + DATA.meta.laws.join(", ") : "Nenhuma lei declarada em governance/organization.py") + ". Rascunho técnico: a validação é do encarregado.", "domain"),
      panel(card("w7", "Onde está o dado pessoal", "Clique numa entidade ou num tipo de dado para filtrar", personalMatrix(view, treated)),
        card("mid w5", "Prazos dos incidentes", "Da ciência até a comunicação", deadlines(p.incidents)),
        card("w6", "Base legal do tratamento", "Entidades por base legal", bars("Base legal", bases.map(function (b) { var n = treated.filter(function (e) { return e.treatment.bases.indexOf(b) >= 0; }).length; return { key: b, label: b.replace(/^[^:]+: /, ""), value: number(n), max: Math.max(treated.length, 1), parts: [[n, COLOR.series]], tip: b + "\n" + many(n, "entidade") + " de " + number(treated.length) }; }), view, "base")),
        card("w6", "Respostas que faltam nos relatórios de impacto", "O alvo é zero", bars("Relatórios de impacto", p.ripd.map(function (i) { return { key: i.id, label: i.id, value: i.missing.length ? number(i.missing.length) : state("good", "ok"), open: true, parts: [[i.missing.length, i.state === "ilegível" ? COLOR.bad : COLOR.warn]], tip: i.id + "\n" + capital(i.state) + ", " + many(i.missing.length, "resposta por preencher", "respostas por preencher") }; }), null, "ripd", function () { filters[view + ".tab"] = "Relatórios de impacto"; redraw("tab:Relatórios de impacto"); }))),
      below(view, "Registros", tabs(view, [["O que é tratado", count(found), function () {
        return table([["Entidade"], ["Titulares"], ["Colunas pessoais", "wrap"], ["Finalidade", "wrap"], ["Base legal", "wrap"], ["Guarda", "wrap"]], found.map(function (e) { var t = e.treatment; return [entityLink(e.id), t.titulares, [t.colunas.join(", "), t.sensiveis.length > 0 && h("div", null, state("warn", "Sensível: " + t.sensiveis.join(", ")))], t.finalidades.join("; "), t.bases.join("; ") || state("warn", "sem base legal"), e.retention || state("warn", "sem prazo")]; }), "Nenhuma entidade com este filtro.");
      }], ["Incidentes", count(p.incidents), function () {
        return table([["Incidente"], ["Situação"], ["Ciência"], ["Entidades"], ["Comunicações"], ["Falta preencher", "num"]], p.incidents.map(function (i) {
          var kind = i.state === "completo" ? "good" : i.state === "em aberto" ? "warn" : "bad";
          return [i.id, state(kind, capital(i.state)), moment(i.discovered_at), i.error || list(i.entities || [], entityLink), i.deadlines.length ? i.deadlines.map(function (d) { return h("div", null, d.lei + ", " + d.para + ": " + (d.feito ? "feita" : d.ate ? "até " + moment(d.ate) : "confira o prazo na lei")); }) : "–", number(i.missing.length)];
        }), "Nenhum incidente registrado.");
      }], ["Relatórios de impacto", count(p.ripd), function () {
        return table([["Relatório"], ["Situação"], ["Pontos de atenção no código", "wrap"], ["Falta preencher", "num"]], p.ripd.map(function (i) { return [i.id, state(i.state === "completo" ? "good" : i.state === "ilegível" ? "bad" : "warn", capital(i.state)), i.error || (i.attention || []).join("; ") || "nenhum", number(i.missing.length)]; }), "Nenhum relatório. Rode daedaluspy privacy ripd.");
      }], ["Eliminações", count(p.erasures), function () {
        return table([["Protocolo"], ["Situação"], ["Quando"], ["Entidades"], ["Linhas tratadas", "num"]], p.erasures.map(function (i) { return [i.request || "–", i.ok ? state("good", "Concluída") : state("bad", i.status || "Não terminou"), moment(i.at), list(i.entities), number(i.rows)]; }), "Nenhuma eliminação feita daqui.");
      }], ["Plano de guarda", count(plans), function () {
        return [r.date && h("p", { "class": "soft" }, "Calculado para " + day(r.date) + (r.applied ? ", já executado." : ". É só o plano: nada foi apagado.")), table([["Entidade"], ["Regra", "wrap"], ["Corte"], ["Partições vencidas", "num"], ["Linhas vencidas", "num"], ["Guarda legal"]], plans.map(function (i) { return [entityLink(i.entity), i.rule, day(i.cutoff), number(i.partitions), number(i.rows), i.legal_hold || "não"]; }), "Sem plano. Rode daedaluspy retention --date <data>.")];
      }]]))];
  }
  function compliancePage() {
    var view = "conformidade", mine = entities(), all = DATA.findings.filter(function (f) { return !scoped() || belongs(f.entity) || belongs(f.pipeline); }), errors = all.filter(function (f) { return f.severity === "error"; }).length;
    var clouds = [["conforme", "Conforme", "good"], ["não conforme", "Não conforme", "bad"], ["outra", "Sem auditoria", "none"]].map(function (c) { return { key: c[0], label: c[1], color: COLOR[c[2]], value: mine.filter(function (e) { return cloudKey(e) === c[0]; }).length }; });
    function cloudKey(e) { return e.cloud === "conforme" || e.cloud === "não conforme" ? e.cloud : "outra"; }
    var codes = unique(all.map(function (f) { return f.code; })).map(function (code) { var own = all.filter(function (f) { return f.code === code; }), bad = own.filter(function (f) { return f.severity === "error"; }).length; return { key: code, label: code, value: number(own.length), open: true, parts: [[bad, COLOR.bad], [own.length - bad, COLOR.warn]], tip: code + "\n" + own[0].message, bad: bad, n: own.length }; }).sort(function (a, b) { return b.bad - a.bad || b.n - a.n; });
    var found = all.filter(function (f) { return passes(view, f, { code: function (x, v) { return x.code === v; } }); });
    return [top("Conformidade", many(errors, "erro") + " e " + many(all.length - errors, "aviso") + ", somando o código, a nuvem e o lake.", "domain"),
      panel(card("mid w4", "A nuvem contra o código", "Última auditoria: " + ago(proof("audit_cloud").at), donut("A nuvem contra o código", clouds, percent(clouds[0].value, mine.length), "conforme", view, "cloud")),
        card("w4", "Achados por código", "Clique para filtrar a lista", codes.length ? bars("Achados por código", codes, view, "code") : h("div", { "class": "nothing" }, state("good", "Nenhum achado."))),
        card("w4", "Validade das medições", "Depois do traço, a medição está velha", proofBars())),
      below(view, "Detalhe", tabs(view, [["Achados", found.length, function () { return searchable(view, found, "código, entidade ou texto", function (f) { return [f.code, f.entity, f.pipeline, f.message].join(" "); }, function (items) { return findingTable(items, "Nenhum achado."); }); }],
        ["Nuvem contra o código", null, function () { return table([["Entidade"], ["Veredito"], ["Domínio"]], mine.filter(function (e) { return passes(view, e, { cloud: function (x, v) { return cloudKey(x) === v; } }); }).map(function (e) { return [entityLink(e.id), show(cloudState(e)), byDomain(e)]; }), "Nenhuma entidade com este filtro."); }],
        ["Medições", null, function () { return [h("p", { "class": "soft" }, "O botão Atualizar, no alto, traz as medições de novo. O automático faz isso sozinho."), table([["Medição"], ["Situação"], ["Última"], ["Vale por"], ["Comando"]], DATA.evidence.filter(function (e) { return passes(view, e, { proof: function (x, v) { return x.id === v; } }); }).map(function (e) { return [e.title, e.state === "em dia" ? state("good", "Em dia") : e.state === "velha" ? state("warn", "Antiga") : state("none", "Nunca medido"), e.at ? moment(e.at) : "–", many(e.max_age_days, "dia"), action(e.command)]; }), "Nenhuma medição com este filtro.")]; }]]))];
  }
  function entityPage(id) {
    var e = entity(id);
    if (!e) { return missing("Esta entidade não está no projeto."); }
    var view = "dado/" + id, q = e.quality || { dimensions: {}, failing: [], score: null }, t = e.treatment, storage = e.storage || {}, found = DATA.findings.filter(function (f) { return f.entity === e.id; }), ids = reach(e.id, DATA.edges), part = neighbours(ids);
    var mode = choice("dado", "Medida", [["linhas", "Linhas"], ["nota", "Nota"]]), days = calendar(e.quality_history.map(function (p) { return p.date; })), byDate = {};
    e.quality_history.forEach(function (p) { byDate[p.date] = p; });
    var trend = mode.value === "nota" ? scoreLines([e], days, e.id, 230) : columns("Linhas por data", days.map(function (d) { var p = byDate[d]; return { key: d, label: day(d).slice(0, 5), name: "Dado de " + day(d), parts: p ? [[p.rows || 0, p.status === "reprovada" ? COLOR.bad : COLOR.series]] : [], tip: day(d) + "\n" + (p ? many(p.rows || 0, "linha") + ", " + p.status : "sem medição") }; }), 230, view, "date");
    return [top(e.id, [e.description, "Camada " + tier(e).toLowerCase() + (e.classification ? ", informação " + (CLASSES[e.classification] || e.classification) : "") + "."].filter(Boolean).join(" "), "days", ["#/catalogo", "Catálogo"]),
      panel(card("mid w5", "Qualidade", q.failing.length ? q.failing.join("; ") : q.score === null ? "Sem medição" : "Nenhuma regra falhou", rings(q.dimensions, number(q.score, 1))),
        card("w7", mode.value === "nota" ? "Nota por data" : "Linhas por data", null, trend, mode.control),
        card("w8", "De onde vem e para onde vai", "Clique num bloco para abrir", h("div", { "class": "fit" }, graph(part.nodes, part.edges, null, function (n) { if (n !== e.id && (entity(n) || pipeline(n))) { location.hash = "#/" + (entity(n) ? "dado/" : "pipeline/") + encodeURIComponent(n); } }))),
        card("w4", "Situação agora", null, facts([["Qualidade", show(qualityState(e))], ["Atualização", show(freshState(e))], ["Nuvem", show(cloudState(e))], ["Carga", show(loadState(e))], ["Idade do dado", hours((e.freshness || {}).age_hours)], ["Dono", e.owner || state("warn", "definir")]]))),
      below(view, "Detalhe", tabs("dado", [["Colunas", e.columns.length, function () { return columnTable(e); }],
        ["Responsáveis e lugar", null, function () { return facts([["Domínio", byDomain(e)], ["Dono", [e.owner || state("warn", "definir"), e.owner_contact && h("div", { "class": "small soft" }, e.owner_contact)]], ["Steward", [e.steward, e.steward_contact && h("div", { "class": "small soft" }, e.steward_contact)]], ["Onde fica", h("code", null, [storage.container, e.layout].filter(Boolean).join("/"))], ["Nuvem", e.home], ["Provedor", storage.provider], ["Formato", e.format], ["Chave", e.primary_key.join(", ")], ["Gravada por", list(e.produced_by, nodeLink)], ["Lida por", list(e.consumed_by, nodeLink)], ["Código", h("code", null, e.file)]]); }],
        t && ["Dado pessoal", e.personal, function () { return facts([["Titulares", t.titulares], ["Colunas", t.colunas.join(", ")], ["Sensíveis", t.sensiveis.join(", ") || "nenhuma"], ["Finalidade", t.finalidades.join("; ")], ["Base legal", t.bases.join("; ")], ["Compartilhamento", t.compartilhamento.join("; ")], ["Transferência internacional", t.transferencia.join(", ") || "nenhuma"], ["Proteção", t.protecao.join(", ")], ["Guarda", e.retention]]); }],
        e.quality_history.length > 0 && ["Medições", e.quality_history.length, function () { return table([["Dado de"], ["Situação"], ["Nota", "num"], ["Linhas", "num"]], e.quality_history.slice().reverse().filter(function (p) { return passes(view, p, { date: function (x, v) { return x.date === v; } }); }).map(function (p) { return [day(p.date), state(p.status === "reprovada" ? "bad" : "good", capital(p.status || "–")), number(p.score, 1), number(p.rows)]; }), "Nenhuma medição nesta data."); }],
        found.length > 0 && ["Achados", found.length, function () { return findingTable(found); }]]))];
  }
  function columnTable(e) {
    return table([["Coluna"], ["Tipo"], ["Aceita vazio"], ["Descrição", "wrap"], ["Regras", "wrap"], ["Dado pessoal"], ["Referência"]], e.columns.map(function (c) {
      return [h("code", { "class": "keep" }, c.name), h("code", null, c.dtype), c.nullable ? "sim" : "não", c.description || "–", c.rules.length ? h("code", null, c.rules.join(", ")) : "–", c.personal ? [c.personal, c.mask && h("div", { "class": "small soft" }, "máscara " + c.mask)] : "–", c.references || "–"];
    }), "Nenhuma coluna declarada.");
  }
  var KINDS = { collect: "lê", step: "passo", validate: "confere", save: "grava" };
  function pipelinePage(id) {
    var p = pipeline(id);
    if (!p) { return missing("Este pipeline não está no projeto."); }
    var view = "pipeline/" + id, days = daysOf([p]), mode = choice("pipeline", "Medida", [["linhas", "Linhas"], ["duração", "Duração"]]), step = choice("passos", "Por passo", [["linhas", "Linhas"], ["duração", "Duração"]]), date = chosen(view).date;
    var run = date ? valid(p, date.value) : p.runs.filter(function (r) { return r.steps.length; })[0], runs = runsOf([p]), kinds = { ok: 0, redone: 0, open: 0 };
    runs.forEach(function (r) { kinds[runKind(r)] += 1; });
    var most = run ? Math.max.apply(null, run.steps.map(function (x) { return x.duration_s || 0; }).concat(1e-9)) : 0;
    return [top(p.id, p.description || (p.in_code ? null : "Tem histórico, mas não está mais no código."), "days", ["#/execucoes", "Execuções"]),
      panel(card("w8", mode.value === "linhas" ? "Linhas gravadas por data" : "Duração por data, em segundos", "Clique num dia para ver os passos dele", columns("Execuções por data", days.map(function (d) {
          var r = valid(p, d), v = !r ? 0 : mode.value === "linhas" ? r.rows : r.duration_s;
          return { key: d, label: day(d).slice(0, 5), name: "Dado de " + day(d), alert: r && !r.ok, parts: r ? [[v || 0, r.ok ? COLOR.series : COLOR.bad]] : [], tip: day(d) + "\n" + (r ? (r.ok ? "Concluída" : "Falhou. " + (r.plain || "")) + "\n" + many(r.rows || 0, "linha") + ", " + seconds(r.duration_s) : "sem execução") };
        }), 230, view, "date"), mode.control),
        card("mid w4", "Resultado das execuções", "Clique para filtrar a lista", donut("Resultado das execuções", [{ key: "ok", label: "Concluídas", value: kinds.ok, color: COLOR.series }, { key: "redone", label: "Já refeitas", value: kinds.redone, color: COLOR.none }, { key: "open", label: "Em aberto", value: kinds.open, color: COLOR.bad }], percent(kinds.ok, runs.length), "concluídas", view, "kind")),
        card("", "O caminho do dado, passo a passo", run ? "Dado de " + day(run.date) + (run.ok ? "" : ", que falhou") : null, run && run.steps.length ? bars("Passos da execução", run.steps.map(function (x) {
          var about = p.steps.filter(function (o) { return o.name === x.name; })[0], failed = x.status === "failed", lostRows = x.kind === "step" && x.rows_in > x.rows_out ? x.rows_in - x.rows_out : 0;
          return { key: x.name, label: [h("span", { "class": "soft" }, (KINDS[x.kind] || x.kind) + " "), x.name], open: true, value: failed ? state("bad", "falhou") : step.value === "linhas" ? number(x.rows_out) + (lostRows ? " (−" + number(lostRows) + ")" : "") : seconds(x.duration_s), parts: step.value === "linhas" ? [[x.rows_out || 0, failed ? COLOR.bad : COLOR.series], [lostRows, COLOR.warn]] : [[(x.duration_s || 0) / most, failed ? COLOR.bad : COLOR.series]], tip: x.name + (about && about.description ? "\n" + about.description : "") + "\nEntraram " + number(x.rows_in) + ", saíram " + number(x.rows_out) + ", em " + seconds(x.duration_s) + (x.error ? "\n" + x.error : "") };
        }), null, null, null, true) : nothing("Esta execução não guardou os passos."), step.control)),
      below(view, "Detalhe", tabs("pipeline", [["Execuções", runs.length, function () { return runTable(runs.filter(function (r) { return passes(view, r, { date: function (x, v) { return x.date === v; }, kind: function (x, v) { return runKind(x) === v; } }); }), false); }],
        ["Responsável e ligações", null, function () { return facts([["Dono", p.owner || state("warn", "definir")], ["Domínio", p.domain], ["Lê", list(p.sources, nodeLink)], ["Grava", p.target ? entityLink(p.target) : "–"], ["Motor", p.engine]]); }]]))];
  }
  function missing(text) { return [top("Não encontrado", text, "", ["#/", "Visão geral"])]; }

  // --- navegação -------------------------------------------------------------------------------
  // --- fonte dos dados -------------------------------------------------------------------------
  // O cadastro é conferido no servidor: a tela só junta os campos. draft guarda o que foi digitado entre uma atualização e outra.
  function sourcePage() {
    if (!origin) { return [top("Fonte dos dados", DATA.meta.live && !asked ? "Carregando..." : "O cadastro fica disponível com o monitor aberto no próprio computador: daedaluspy monitor.", "alone")]; }
    var given = origin.given || {}, clouds = origin.clouds;
    if (!draft) { draft = Object.assign({ cloud: clouds[0].id, folder: "monitor", every: 15 }, given); }
    var cloud = clouds.filter(function (c) { return c.id === draft.cloud; })[0];
    function input(key, label, example) {
      var box = h("input", { type: "text", value: draft[key] || "", placeholder: example, autocomplete: "off", spellcheck: "false", "data-key": "source:" + key });
      box.addEventListener("input", function () { draft[key] = box.value; });
      return h("label", null, label, box);
    }
    function ask(save) {
      var body = { cloud: cloud.id, folder: (draft.folder || "").trim(), every: Number(draft.every) };
      cloud.fields.forEach(function (f) { body[f.key] = (draft[f.key] || "").trim(); });
      trial = { busy: true }; redraw(save ? "source-save" : "source-test");
      post("source", { source: body, save: save }).then(function (answer) { return answer.ok ? answer.json() : { ok: false, message: "O monitor recusou o pedido. Recarregue a página." }; })
        .catch(function () { return { ok: false, message: "Sem conexão com o monitor." }; })
        .then(function (answer) { trial = answer; render(true); look(); });
    }
    var rhythm = h("select", { "data-key": "source:every" }, EVERY.map(function (e) { return h("option", { value: e[0], selected: e[0] === Number(draft.every) }, e[1]); }));
    rhythm.addEventListener("input", function () { draft.every = Number(rhythm.value); });
    var wait = trial && trial.busy, test = press(h("button", { type: "button", "class": "btn plain", disabled: wait, "data-key": "source-test" }, wait ? "Testando..." : "Testar"), function () { ask(false); }), keep = press(h("button", { type: "button", "class": "btn", disabled: wait, "data-key": "source-save" }, "Salvar e usar"), function () { ask(true); });
    var answer = trial && !wait && h("div", { "class": "answer", role: "status" }, state(trial.ok ? "good" : "bad", trial.ok ? (trial.saved ? "Salvo em " + origin.file + ". " : "") + trial.message : "Não abriu. Nada foi salvo."),
      trial.ok ? h("p", null, trial.environments.length ? "Ambientes publicados: " + trial.environments.join(", ") + "." : "Nenhum ambiente publicou aqui ainda. O passo 2 publica o primeiro.") : [h("p", null, trial.message), trial.fix && h("p", { "class": "soft" }, capital(trial.fix) + ".")]);
    return [top("Fonte dos dados", origin.name ? "Lendo de " + origin.name + (origin.registered ? "." : ", só nesta sessão.") : "Nenhum lugar cadastrado: a página mostra só o que foi medido neste computador.", "alone"),
      panel(card("w8", "Onde os ambientes publicam", "O mesmo lugar para todos. Pode ser uma nuvem diferente da do lake", h("div", { "class": "form" },
        segmented("Nuvem da fonte", clouds.map(function (c) { return [c.id, c.label]; }), cloud.id, function (id) { draft.cloud = id; trial = null; }),
        h("div", { "class": "inputs" }, cloud.fields.map(function (f) { return input(f.key, f.label, f.example); }), input("folder", "Pasta", "monitor"), h("label", null, "Buscar", rhythm)),
        h("div", { "class": "acts" }, test, keep), answer)),
      card("mid w4", "Permissões: " + cloud.label, "Nenhuma senha é pedida nem guardada aqui", h("dl", { "class": "roles" }, h("dt", null, "Quem abre o monitor"), h("dd", null, cloud.read), h("dt", null, "O job de cada ambiente"), h("dd", null, cloud.write), h("dt", null, "Entrar neste computador"), h("dd", null, h("code", null, cloud.login))))),
      h("section", { "class": "under" }, h("header", null, h("h2", null, "Como ligar um ambiente")), h("ol", { "class": "how" },
        h("li", null, h("b", null, "Salve o cadastro e envie para o git. "), "O arquivo ", h("code", null, origin.file), " vale para todos os ambientes e não tem segredo."),
        h("li", null, h("b", null, "No job de cada ambiente, depois das cargas, meça e publique:"), action("daedaluspy monitor --collect --publish --env prod")),
        h("li", null, h("b", null, "Abra o monitor. "), "Ele busca no lugar cadastrado, pelo botão Atualizar ou sozinho.")))];
  }

  var VIEWS = [["", "Visão geral", overview, "compass"], ["governanca", "Governança", governancePage, "target"], ["ambientes", "Ambientes", environmentsPage, "layers"], ["execucoes", "Execuções", runsPage, "workflow"], ["qualidade", "Qualidade", qualityPage, "gauge"], ["catalogo", "Catálogo", catalogPage, "database"],
    ["linhagem", "Linhagem", lineagePage, "branch"], ["privacidade", "Privacidade", privacyPage, "user"], ["conformidade", "Conformidade", compliancePage, "shield"]];
  var AREAS = { "Execuções": "execucoes", "Qualidade": "qualidade", "Atualização": "qualidade", "Privacidade": "privacidade", "Conformidade": "conformidade", "Medições": "conformidade", "Responsáveis": "governanca" };
  var PARENT = { dado: "catalogo", pipeline: "execucoes" };

  function waitingPage() {
    var failed = collector && collector.errors.length;
    return [top(failed ? "Ainda sem dados" : "Buscando os ambientes", failed ? "O lugar cadastrado não respondeu. O motivo está acima." : "A página abre sozinha quando o lugar cadastrado responder.", "alone")];
  }
  function decode(text) { try { return decodeURIComponent(text); } catch (error) { return text; } }
  function render(keep) {
    var parts = location.hash.replace(/^#\/?/, "").split("/"), name = parts[0], id = decode(parts.slice(1).join("/"));
    if (name === "conteudo") { main.focus(); return; }
    var scroll = window.scrollY, view = VIEWS.filter(function (v) { return v[0] === name; })[0], shifts = [].slice.call(main.querySelectorAll(".heat, .flow")).map(function (n) { return n.scrollLeft; });
    watcher.disconnect();
    var page = name === "dado" ? entityPage(id) : name === "pipeline" ? pipelinePage(id) : name === "fonte" ? sourcePage() : DATA.meta.waiting ? waitingPage() : view ? view[2]() : missing("Esta página não existe.");
    hideTip();
    main.style.minHeight = keep ? main.offsetHeight + "px" : "";  // a tela não pula enquanto os gráficos se redesenham
    main.textContent = "";
    main.classList.toggle("enter", !keep);
    if (DATA.meta.code_error) { put(main, [h("div", { "class": "notice", role: "alert" }, h("strong", null, "O código do projeto não carregou. "), "A tela mostra a última versão boa. ", DATA.meta.code_error)]); }
    if (DATA.meta.targets_error) { put(main, [h("div", { "class": "notice", role: "alert" }, h("strong", null, "As metas do projeto não valeram. "), DATA.meta.targets_error + " A tela usa as metas de fábrica.")]); }
    if (origin && !origin.name && name !== "fonte") { put(main, [h("div", { "class": "notice soft-notice" }, h("strong", null, "Só este computador. "), "Para ver todos os ambientes, ", h("a", { href: "#/fonte" }, "cadastre o lugar na nuvem"), ".")]); }
    if (collector && collector.errors.length) { put(main, [h("div", { "class": "notice", role: "alert" }, h("strong", null, "A última atualização não trouxe tudo. "), collector.errors.join(" "))]); }
    put(main, page);
    var counts = {}, nav = document.getElementById("nav");
    DATA.attention.forEach(function (item) { if (item.severity === "critical") { var a = AREAS[groupOf(item)]; counts[a] = (counts[a] || 0) + 1; } });
    nav.textContent = "";
    put(nav, VIEWS.map(function (v) {
      return h("a", { href: "#/" + v[0], "aria-current": (PARENT[name] || name) === v[0] ? "page" : null }, symbol(v[3]), v[1], counts[v[0]] > 0 && h("span", { "class": "count", "aria-label": many(counts[v[0]], "crítico") }, counts[v[0]]));
    }));
    document.getElementById("project").textContent = DATA.meta.project;
    document.getElementById("org").textContent = DATA.meta.organization ? ", " + DATA.meta.organization : "";
    document.title = (DATA.summary.critical ? "(" + DATA.summary.critical + ") " : "") + main.querySelector("h1").textContent + " · " + DATA.meta.project;
    [].slice.call(main.querySelectorAll(".heat, .flow")).forEach(function (n, i) { n.scrollLeft = keep && shifts[i] !== undefined ? shifts[i] : n.classList.contains("days") ? n.scrollWidth : 0; });  // o dia mais novo à vista
    window.scrollTo(0, keep ? scroll : 0);
    if (keep) { requestAnimationFrame(function () { requestAnimationFrame(function () { main.style.minHeight = ""; }); }); }
    clock();
  }
  function clock() {
    var text = !DATA.meta.live ? "Retrato de " + moment(DATA.meta.generated_at) : lost ? "Sem conexão. Dados de " + moment(DATA.meta.generated_at) : "Ao vivo. " + (DATA.meta.published_at ? capital(scope.env) + " publicou " + ago(DATA.meta.published_at) : "Medido " + ago(newest()));
    var live = document.getElementById("live");
    live.className = !DATA.meta.live ? "" : lost ? "off" : "on";
    if (live.textContent !== text) { live.textContent = text; }
  }
  function newest() { return DATA.evidence.map(function (e) { return e.at; }).filter(Boolean).sort().pop(); }
  // O botão e o automático. Só existem ao vivo, no próprio computador; o servidor decide o que roda.
  var EVERY = [[0, "Desligado"], [5, "A cada 5 min"], [15, "A cada 15 min"], [60, "A cada hora"], [360, "A cada 6 horas"], [1440, "Uma vez por dia"]];
  var button = document.getElementById("collect"), every = document.getElementById("every"), box = document.getElementById("refresh");
  function post(path, body) { return fetch(path, { method: "POST", headers: { "Content-Type": "application/json", "X-Daedaluspy-Token": token }, body: JSON.stringify(body) }); }
  function send(path, body) { return post(path, body).then(function () { look(); }); }
  function control() {
    box.hidden = !collector;
    if (!collector) { return; }
    var where = document.getElementById("source");
    where.textContent = origin && origin.name ? "Fonte: " + origin.name : "Fonte: este computador";
    where.className = origin && origin.name ? "" : "warn";
    var step = collector.step;
    button.disabled = collector.running;
    button.textContent = step ? step.title + (step.total > 1 ? " (" + step.number + " de " + step.total + ")" : "") : "Atualizar";
    button.title = collector.kind === "buscar" ? "Busca o que cada ambiente publicou. Não mede nada." : "Mede agora com a sua identidade: atualização, qualidade das partições novas, nuvem e guarda. Numa nuvem, a leitura pode ter custo.";
    if (document.activeElement !== every) { every.value = String(collector.minutes); }
    every.title = collector.next ? "Próxima às " + new Date(collector.next).toLocaleTimeString("pt-BR", { hour: "2-digit", minute: "2-digit" }) : "";
  }
  function takeControl() {
    put(every, EVERY.map(function (e) { return h("option", { value: e[0] }, e[1]); }));
    button.addEventListener("click", function () { button.disabled = true; send("collect", {}); });
    every.addEventListener("change", function () { send("every", { minutes: Number(every.value) }); });
  }
  // Quem está digitando não perde o campo: a tela nova espera a pessoa sair dele.
  function busy() { var at = document.activeElement; return at && main.contains(at) && /^(INPUT|SELECT)$/.test(at.tagName); }
  function refresh() { if (busy()) { waiting = true; } else { waiting = false; render(true); } }
  var timer = null;
  function look() { clearTimeout(timer); poll(); }
  function poll() {
    fetch("data.json?version=" + encodeURIComponent(version), { cache: "no-store" }).then(function (response) {
      if (!response.ok) { throw new Error(response.status); }
      return response.json();
    }).then(function (body) {
      lost = false;
      DATA.meta.generated_at = body.at;
      var errors = collector ? collector.errors.join() : "", next = body.collector || null;
      collector = next;
      token = next ? next.token : "";
      var before = origin ? origin.name : null, first = !asked;
      asked = true;
      origin = body.source || null;
      if (body.data) { version = body.version; PAGE = body.data; enter(PAGE[scope.env] ? scope.env : Object.keys(PAGE)[0]); refresh(); }
      else if ((next && next.errors.join() !== errors) || (first && !body.source && location.hash === "#/fonte") || (origin && (first || origin.name !== before))) { refresh(); }
    }).catch(function () { lost = true; }).then(function () { clock(); control(); clearTimeout(timer); timer = setTimeout(poll, collector && collector.running ? 1000 : POLL); });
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
  (function () {
    var names = Object.keys(PAGE), saved = "";
    try { saved = localStorage.getItem("daedaluspy-ambiente") || ""; } catch (error) { saved = ""; }
    if (names.length) { scope.env = PAGE[saved] ? saved : names[0]; DATA = PAGE[scope.env]; }
  })();
  if (!DATA) { main.textContent = "Os dados não carregaram. Rode daedaluspy monitor de novo."; return; }
  var rail = document.getElementById("rail"), menu = document.getElementById("menu");
  function openMenu(open) { rail.classList.toggle("open", open); menu.setAttribute("aria-expanded", open ? "true" : "false"); }
  menu.addEventListener("click", function () { openMenu(!rail.classList.contains("open")); });
  window.addEventListener("hashchange", function () { openMenu(false); render(false); });
  main.addEventListener("focusout", function () { setTimeout(function () { if (waiting && !busy()) { refresh(); } }, 0); });
  render(false);
  if (DATA.meta.live) { version = window.DAEDALUSPY_MONITOR_VERSION; takeControl(); poll(); }
})();
