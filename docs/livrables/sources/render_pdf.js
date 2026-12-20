// Rend une page HTML locale en PDF avec Chrome (playwright-core). Usage : node render_pdf.js page.html sortie.pdf
const path = require("path");
const { chromium } = require("playwright-core");
(async () => {
  const [src, out] = process.argv.slice(2);
  const browser = await chromium.launch({ executablePath: "C:/Program Files/Google/Chrome/Application/chrome.exe" });
  try {
    const page = await browser.newPage();
    await page.goto("file:///" + path.resolve(src).replace(/\\/g, "/"), { waitUntil: "load" });
    await page.evaluate(() => document.fonts.ready);
    await page.pdf({ path: out, preferCSSPageSize: true, printBackground: true, tagged: true });
  } finally {
    await browser.close();
  }
})().catch((e) => { console.error(e); process.exit(1); });
