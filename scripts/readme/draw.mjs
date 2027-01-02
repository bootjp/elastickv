// Run this file with Node, then run draw-readme's picture.mjs rebuild.
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const out = join(root, "assets/readme");

// The surface, ink and accent colors come from the Admin Dashboard palette.
const palettes = {
  light: {
    surface: "#f0f2f7", plot: "#fafafc", ink: "#111827", muted: "#465570",
    accent: "#2563eb", emphasis: "#1844a5", rule: "#6e809e", soft: "#ccd5e4",
    blue: "#e2ebff", cell: "#f9fbff",
  },
  dark: {
    surface: "#182136", plot: "#111a2b", ink: "#e2e8f0", muted: "#b0bfd5",
    accent: "#60a5fa", emphasis: "#a6ccff", rule: "#8295b4", soft: "#3d4e6b",
    blue: "#203859", cell: "#202c44",
  },
};

const labels = {
  title: "Elastickv",
  architecture: "Architecture",
  apps: ["Applications and existing clients"],
  adapters: ["Protocol adapters:", "Redis / DynamoDB / S3 / SQS / gRPC"],
  routing: ["Shard routing and", "transaction coordination"],
  catalog: ["Route catalog:", "key ranges → Raft groups"],
  metadata: ["Routing metadata"],
  write: ["Writes to owning group"],
  group: ["One Raft group, replicated across nodes"],
  leader: ["Leader replica"],
  follower: ["Follower replica"],
  disk: ["Local MVCC storage"],
  replication: ["Raft replication"],
};

function luminance(hex) {
  const channels = hex.slice(1).match(/../g).map(channel => parseInt(channel, 16) / 255);
  const [red, green, blue] = channels.map(channel => channel <= 0.04045
    ? channel / 12.92
    : ((channel + 0.055) / 1.055) ** 2.4);
  return 0.2126 * red + 0.7152 * green + 0.0722 * blue;
}

function checkContrast(theme, palette) {
  // Panel fills are opaque, so the GitHub background does not affect these pairs.
  const checks = [
    ["ink", "surface", 4.5], ["ink", "cell", 4.5], ["ink", "plot", 4.5],
    ["muted", "surface", 4.5], ["emphasis", "blue", 4.5], ["emphasis", "plot", 4.5],
    ["rule", "surface", 3], ["rule", "plot", 3], ["accent", "plot", 3],
    ["accent", "surface", 3], ["accent", "blue", 3],
  ];
  for (const [foreground, background, minimum] of checks) {
    const colors = [luminance(palette[foreground]), luminance(palette[background])];
    const ratio = (Math.max(...colors) + 0.05) / (Math.min(...colors) + 0.05);
    assert(ratio >= minimum, `${theme} ${foreground}/${background} contrast: ${ratio.toFixed(2)} < ${minimum}`);
  }
}

const escape = (s) => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;");
const rect = (x, y, w, h, style, radius = 0) =>
  `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${radius}" class="${style}"/>`;
const path = (d, style) => `<path d="${d}" class="${style}"/>`;
const dot = (x, y, r, style) => `<circle cx="${x}" cy="${y}" r="${r}" class="${style}"/>`;

function words(lines, x, y, size, style = "ink", { start = false, bold = false, gap = size + 3 } = {}) {
  return lines.map((line, i) =>
    `<text x="${x}" y="${y + i * gap}" font-size="${size}" text-anchor="${start ? "start" : "middle"}" font-weight="${bold ? "650" : "450"}" class="${style}">${escape(line)}</text>`
  ).join("\n");
}

function svg(width, height, palette, title, body) {
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">
<title>${escape(title)}</title>
<style>
  text { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; }
  .ink { fill: ${palette.ink}; }
  .muted { fill: ${palette.muted}; }
  .emphasis { fill: ${palette.emphasis}; }
  .frame { fill: ${palette.surface}; stroke: ${palette.soft}; }
  .plot { fill: ${palette.plot}; stroke: ${palette.soft}; }
  .cell { fill: ${palette.cell}; stroke: ${palette.rule}; }
  .blue { fill: ${palette.blue}; stroke: ${palette.accent}; }
  .grid { fill: none; stroke: ${palette.soft}; }
  .flow, .replicate, .dashed { fill: none; stroke-width: 1.6; stroke-linejoin: round; stroke-linecap: round; }
  .flow { stroke: ${palette.rule}; }
  .replicate { stroke: ${palette.accent}; }
  .dashed { stroke: ${palette.rule}; stroke-dasharray: 4 4; }
  .flow-tip { fill: ${palette.rule}; }
  .replicate-tip { fill: ${palette.accent}; }
  .register { fill: ${palette.plot}; stroke: ${palette.accent}; stroke-width: 1.5; }
  .contact { fill: ${palette.accent}; }
</style>
${body.join("\n")}
</svg>
`;
}

function arrow(x, y, direction, style = "flow") {
  const tips = {
    down: `M${x - 4} ${y - 6}l4 6 4-6z`,
    left: `M${x + 6} ${y - 4}l-6 4 6 4z`,
    right: `M${x - 6} ${y - 4}l6 4-6 4z`,
  };
  return path(tips[direction], `${style}-tip`);
}

function register(x, y, scale) {
  return [
    `<g transform="translate(${x} ${y}) scale(${scale})">`,
    path("M0 54H34V14H90M34 54H90M34 54V94H90", "replicate"),
    dot(2, 54, 3, "contact"), dot(34, 54, 3, "contact"),
    ...[14, 54, 94].flatMap((row, i) => [
      rect(90, row - 11, 91, 22, i === 1 ? "blue" : "register", 3),
      path(`M104 ${row - 5}v10m9-10v10m9-10v10m9-10v10`, "grid"),
      path(`M140 ${row}h18`, "replicate"),
      dot(169, row, 2.3, "contact"),
    ]),
    "</g>",
  ];
}

function title(width, palette) {
  const phone = width < 400;
  const height = phone ? 108 : width < 600 ? 134 : 164;
  const wordSize = phone ? 39 : width < 600 ? 53 : 72;
  const wordX = phone ? 17 : width < 600 ? 25 : 36;
  const wordY = Math.round((height + wordSize * 0.68) / 2);
  const scale = phone ? 0.6 : width < 600 ? 0.79 : width < 800 ? 0.98 : 1.22;
  const markX = Math.round(width - 181 * scale - wordX);
  const markY = Math.round((height - 108 * scale) / 2);
  return svg(width, height, palette, labels.title, [
    rect(0.5, 0.5, width - 1, height - 1, "frame", 8),
    words([labels.title], wordX, wordY, wordSize, "ink", { start: true, bold: true }),
    ...register(markX, markY, scale),
  ]);
}

function labelBox(x, y, width, lines, style = "cell", size = 17, height = 42) {
  const gap = size + 3;
  const baseline = y + Math.round((height + size * 0.70 - (lines.length - 1) * gap) / 2);
  return [
    rect(x, y, width, height, style, 4),
    words(lines, x + width / 2, baseline, size, style === "blue" ? "emphasis" : "ink", { bold: style === "blue", gap }),
  ];
}

function wideArchitecture(width, palette) {
  const middle = width / 2;
  const routingWidth = Math.round(width * 0.48);
  const route = 20 + routingWidth / 2;
  const end = 20 + routingWidth;
  const catalog = width - 232;
  const left = Math.round(width * 0.19);
  const right = width - left;
  const diskWidth = width < 700 ? 166 : 190;
  const metadataBaseline = width < 700 ? 166 : 191;
  return svg(width, 532, palette, labels.architecture, [
    rect(0.5, 0.5, width - 1, 531, "frame", 8),
    rect(20, 291, width - 40, 220, "plot", 6),
    path(`M${route} 58V79M${route} 148V172M${route} 228V279H${middle}V291`, "flow"),
    ...[79, 172].map(y => arrow(route, y, "down")), arrow(middle, 291, "down"),
    path(`M${catalog} 202H${end + 4}`, "dashed"), arrow(end, 202, "left"),
    words(labels.metadata, (end + catalog) / 2, metadataBaseline, 16, "muted"),
    words(labels.write, route + 12, 265, 17, "muted", { start: true }),
    ...labelBox(20, 16, routingWidth, labels.apps),
    ...labelBox(20, 79, routingWidth, labels.adapters, "cell", 17, 69),
    ...labelBox(20, 172, routingWidth, labels.routing, "blue", 18, 56),
    ...labelBox(catalog, 172, 212, labels.catalog, "cell", 16, 60),
    words(labels.group, middle, 319, 19, "ink", { bold: true }),
    path(`M${middle} 326V338`, "flow"), arrow(middle, 338, "down"),
    path(`M${middle - 73} 359H${left}V401M${middle + 73} 359H${right}V401`, "replicate"),
    arrow(left, 401, "down", "replicate"), arrow(right, 401, "down", "replicate"),
    words(labels.replication, left, 347, 16, "emphasis"),
    words(labels.replication, right, 347, 16, "emphasis"),
    path(`M${left} 443V456M${middle} 380V456M${right} 443V456`, "flow"),
    ...[left, middle, right].map(x => arrow(x, 456, "down")),
    ...labelBox(middle - 73, 338, 146, labels.leader, "blue"),
    ...labelBox(left - 73, 401, 146, labels.follower),
    ...labelBox(right - 73, 401, 146, labels.follower),
    ...[left, middle, right].flatMap(x => labelBox(x - diskWidth / 2, 456, diskWidth, labels.disk, "cell", 16, 39)),
  ]);
}

function narrowArchitecture(width, palette) {
  const middle = width / 2;
  const left = Math.round(width * 0.255);
  const right = width - left;
  const nodeWidth = Math.min(175, left * 2 - 32);
  const adapterLines = width < 400
    ? ["Protocol adapters:", "Redis / DynamoDB / S3", "SQS / gRPC"]
    : labels.adapters;
  return svg(width, 760, palette, labels.architecture, [
    rect(0.5, 0.5, width - 1, 759, "frame", 8),
    rect(12, 408, width - 24, 339, "plot", 6),
    path(`M${middle} 56V75M${middle} 361V408M${middle} 462V477`, "flow"),
    ...[75, 408, 477].map(y => arrow(middle, y, "down")),
    path("M26 122H16V331H42", "flow"), arrow(43, 331, "right"),
    path(`M${middle} 237V302`, "dashed"), arrow(middle, 302, "down"),
    words(labels.metadata, middle + 12, 271, 17, "muted", { start: true }),
    words(width < 400 ? ["Writes to", "owning group"] : labels.write,
      middle + 12, width < 400 ? 380 : 389, 17, "muted", { start: true, gap: 18 }),
    ...labelBox(14, 14, width - 28, labels.apps),
    ...labelBox(26, 75, width - 40, adapterLines, "cell", 17, 80),
    ...labelBox(43, 174, width - 72, labels.catalog, "cell", 17, 63),
    ...labelBox(43, 302, width - 72, labels.routing, "blue", 18, 59),
    words(["One Raft group,", "replicated across nodes"], middle, 433, 17, "ink", { bold: true }),
    path(`M${middle - 68} 498H28V618H${left}V640M${middle + 68} 498H${width - 28}V618H${right}V640`, "replicate"),
    arrow(left, 640, "down", "replicate"), arrow(right, 640, "down", "replicate"),
    words(labels.replication, middle, 608, 17, "emphasis"),
    path(`M${middle} 519V543M${left} 680V694M${right} 680V694`, "flow"),
    arrow(middle, 543, "down"), arrow(left, 694, "down"), arrow(right, 694, "down"),
    ...labelBox(middle - 68, 477, 136, labels.leader, "blue"),
    ...labelBox(middle - 86, 543, 172, labels.disk, "cell", 17, 41),
    ...labelBox(left - nodeWidth / 2, 640, nodeWidth, labels.follower, "cell", 17, 40),
    ...labelBox(right - nodeWidth / 2, 640, nodeWidth, labels.follower, "cell", 17, 40),
    ...[left, right].flatMap(x => labelBox(x - nodeWidth / 2, 694, nodeWidth, ["Local MVCC", "storage"], "cell", 17, 46)),
  ]);
}

const tiers = [["-narrow", 324], ["-compact", 460], ["-mid", 620], ["", 838]];

mkdirSync(out, { recursive: true });
for (const [theme, palette] of Object.entries(palettes)) {
  checkContrast(theme, palette);
  for (const [tier, width] of tiers) {
    writeFileSync(join(out, `title${tier}-${theme}.svg`), title(width, palette));
    const architecture = width < 600 ? narrowArchitecture : wideArchitecture;
    writeFileSync(join(out, `architecture${tier}-${theme}.svg`), architecture(width, palette));
  }
}

const architectureAlt = [
  `${labels.architecture}. ${labels.apps[0]} send requests through the protocol adapters (${labels.adapters[1]}) to shard routing and transaction coordination.`,
  `${labels.catalog.join(" ")}. The catalog supplies ${labels.metadata[0].toLowerCase()} to the routing layer.`,
  "Writes go to the owning group's leader replica. One Raft group, replicated across nodes, is shown.",
  `${labels.replication[0]} carries the leader's writes to both follower replicas.`,
  "The leader and each follower apply committed changes to their own local MVCC storage.",
].join(" ");

const config = {
  figures: {
    title: { alt: labels.title },
    architecture: { alt: architectureAlt },
  },
};
writeFileSync(join(root, "draw-readme.config.json"), JSON.stringify(config, null, 2) + "\n");
