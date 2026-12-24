import { build } from "esbuild";
import { readFileSync, writeFileSync } from "node:fs";

const { outputFiles } = await build({
  entryPoints: ["view.js"], bundle: true, minify: true, format: "iife", target: "es2022",
  charset: "ascii", write: false, outdir: "out",
});
const text = (ext) => outputFiles.find((f) => f.path.endsWith(ext)).text;
const html = readFileSync("view.html", "utf8")
  .replace("/*CSS*/", () => text(".css"))
  .replace("/*JS*/", () => text(".js").replaceAll("</script", "<\\/script").replaceAll("<!--", "\\x3c!--"));
writeFileSync("../internal/tools/view.html", html);
console.log(`view.html ${(html.length / 1024).toFixed(0)} KB`);
