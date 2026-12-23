import { chromium } from "playwright";
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { resolve } from "node:path";

const base = process.env.WEB_URL || "http://localhost:5173";
const browser = await chromium.launch({ channel: "msedge", headless: true });
const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
const captures = resolve("../captures");
await mkdir(captures, { recursive: true });
try {
  await page.goto(base + "/#dashboard");
  await page
    .getByRole("heading", { name: "Tableau de bord", exact: true })
    .waitFor();
  await page
    .locator(".metric-value")
    .first()
    .filter({ hasText: /[1-9]/ })
    .waitFor();
  await page.locator(".recharts-surface").first().waitFor();
  await page.screenshot({
    path: resolve(captures, "11-dashboard.png"),
    fullPage: true,
  });
  const firstResponse = page.waitForResponse(
    (r) => r.url().endsWith("/api/live") && r.ok(),
  );
  await page.getByRole("link", { name: "Temps réel", exact: true }).click();
  const first = await (await firstResponse).json();
  assert(first.length > 0 && first[0].measurement);
  await page.locator(".machine-card").first().waitFor();
  let updated = false;
  for (let attempt = 0; attempt < 5; attempt++) {
    const response = await page.waitForResponse(
      (r) => r.url().endsWith("/api/live") && r.ok(),
      { timeout: 10000 },
    );
    const next = await response.json();
    if (next[0].measurement?.event_id !== first[0].measurement.event_id) {
      await page
        .locator(".machine-card")
        .first()
        .getByText(
          Number(next[0].measurement.temperature).toLocaleString("fr-FR", {
            minimumFractionDigits: 1,
            maximumFractionDigits: 1,
          }) + " °C",
          { exact: true },
        )
        .waitFor();
      updated = true;
      break;
    }
  }
  assert(updated, "Les mesures en direct doivent évoluer");
  await page.screenshot({
    path: resolve(captures, "12-live.png"),
    fullPage: true,
  });
  for (const [label, heading] of [
    ["Machines", "Parc industriel"],
    ["Ouvriers", "Équipe de production"],
    ["Catalogue pièces", "Catalogue de production"],
    ["Historique & analyse", "Fenêtres agrégées"],
    ["Centre d’alertes", "Journal des incidents"],
    ["Pipeline Big Data", "Chaîne de traitement"],
  ]) {
    await page.getByRole("link", { name: label, exact: true }).click();
    await page.getByRole("heading", { name: heading, exact: true }).waitFor();
  }
  const pipeline = await (await page.request.get(base + "/api/pipeline")).json();
  if (pipeline.ml_evaluation) {
    await page.getByRole("heading", { name: "Évaluation Isolation Forest", exact: true }).waitFor();
    await page.screenshot({ path: resolve(captures, "21-ml.png"), fullPage: true });
    console.log("PASS interface Isolation Forest et résultats d'évaluation réels");
  }
  await page.getByRole("link", { name: "Ouvriers", exact: true }).click();
  await page.getByRole("button", { name: "Ajouter ouvrier" }).click();
  const name = "Test UI " + Date.now();
  await page.getByLabel("Nom", { exact: true }).fill(name);
  await page.getByRole("button", { name: "Enregistrer" }).click();
  const row = page.getByRole("row").filter({ hasText: name });
  await row.waitFor();
  await row.getByTitle("Modifier").click();
  await page.getByLabel("Fonction").fill("Opérateur test");
  await page.getByRole("button", { name: "Enregistrer" }).click();
  await row.getByText("Opérateur test", { exact: true }).waitFor();
  page.once("dialog", (dialog) => dialog.accept());
  await row.getByTitle("Supprimer").click();
  await row.waitFor({ state: "detached" });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(base + "/#dashboard");
  await page
    .getByRole("heading", { name: "Tableau de bord", exact: true })
    .waitFor();
  assert(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth + 1,
    ),
    "Aucun débordement horizontal mobile",
  );
  assert.deepEqual(errors, []);
  console.log(
    "PASS React : 8 pages, actualisation réelle, CRUD ouvrier, affichage mobile et aucune erreur JavaScript",
  );
} finally {
  await browser.close();
}
