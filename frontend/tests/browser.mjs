import { chromium } from "playwright";
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { resolve } from "node:path";

const base = process.env.WEB_URL || "http://localhost:5173";
const browser = await chromium.launch({ channel: "msedge", headless: true });
const page = await browser.newPage({
  viewport: { width: 1440, height: 900 },
  deviceScaleFactor: 1,
});
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
const captures = resolve("../captures");
await mkdir(captures, { recursive: true });
const pages = [
  ["dashboard", "Tableau de bord"],
  ["live", "Temps réel"],
  ["machines", "Machines"],
  ["workers", "Ouvriers"],
  ["parts", "Catalogue pièces"],
  ["history", "Historique & analyse"],
  ["alerts", "Centre d’alertes"],
  ["pipeline", "Pipeline Big Data"],
];
async function checkLayout(route, heading, width) {
  await page.goto(base + "/#" + route);
  await page.locator(".page-title h1").filter({ hasText: heading }).waitFor();
  if (route === "live") await page.locator(".machine-card").first().waitFor();
  else if (route === "pipeline")
    await page
      .locator(".service-card")
      .first()
      .getByText("Opérationnel", { exact: true })
      .waitFor();
  else if (route === "dashboard")
    await page
      .locator(".metric-value")
      .first()
      .filter({ hasText: /[1-9]/ })
      .waitFor();
  else await page.locator("table tbody tr").first().waitFor();
  const layout = await page.evaluate(() => ({
    scale: visualViewport.scale,
    dpr: devicePixelRatio,
    globalOverflow: document.documentElement.scrollWidth - innerWidth,
    clippedMetrics: [...document.querySelectorAll(".metric-value")].filter(
      (el) => el.scrollWidth > el.clientWidth + 2,
    ).length,
    scrollableTables: [...document.querySelectorAll(".table-wrap")].filter(
      (el) => el.scrollWidth > el.clientWidth + 2,
    ).length,
  }));
  assert.equal(layout.scale, 1);
  assert.equal(layout.dpr, 1);
  assert(
    layout.globalOverflow <= 1,
    `${route} ${width}px : débordement ${layout.globalOverflow}`,
  );
  assert.equal(
    layout.clippedMetrics,
    0,
    `${route} ${width}px : indicateur tronqué`,
  );
  console.log(
    `PASS layout ${route} ${width}px zoom 100% — ${layout.scrollableTables} tableaux défilants`,
  );
  if (width === 1366)
    await page.screenshot({
      path: resolve(captures, `audit-${route}.png`),
      fullPage: false,
    });
}
async function waitForMeasurement(machine, scenario) {
  for (let i = 0; i < 30; i++) {
    const result = await (
      await page.request.get(base + "/api/live?machine_id=" + machine)
    ).json();
    if (
      result[0]?.measurement?.source === "manual_demo" &&
      result[0].measurement.scenario === scenario
    )
      return result[0];
    await page.waitForTimeout(1000);
  }
  throw new Error("Mesure simulée non reçue : " + scenario);
}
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
  const liveCard = page
    .locator(".machine-card[data-event-id]:not([data-event-id=''])")
    .first();
  await liveCard.waitFor();
  const initialEventId = await liveCard.getAttribute("data-event-id");
  await page.waitForFunction(
    (initial) => {
      const card = document.querySelector(
        ".machine-card[data-event-id]:not([data-event-id=''])",
      );
      return card && card.getAttribute("data-event-id") !== initial;
    },
    initialEventId,
    { timeout: 60000 },
  );
  assert.notEqual(await liveCard.getAttribute("data-event-id"), initialEventId);
  await liveCard
    .locator(".machine-timestamp")
    .filter({ hasText: /\d{2}:\d{2}:\d{2}/ })
    .waitFor();
  console.log(
    "PASS mise à jour réelle du UUID et de l'heure affichés dans la carte",
  );
  const machine = first.find((item) => item.machine.active).machine.id;
  await page.getByLabel("Machine à piloter").selectOption(machine);
  await page.getByLabel("Durée (secondes)").selectOption("30");
  for (const scenario of ["overheat", "vibration", "stop", "recovery"]) {
    await page
      .getByRole("combobox", { name: "Scénario de simulation" })
      .selectOption(scenario);
    const submitted = page.waitForResponse(
      (r) => r.url().includes("/api/simulation/") && r.status() === 202,
    );
    await page.getByRole("button", { name: "Déclencher", exact: true }).click();
    await submitted;
    const measurement = await waitForMeasurement(machine, scenario);
    assert.equal(measurement.measurement.scenario, scenario);
    if (scenario !== "recovery") {
      let incident;
      for (let i = 0; i < 20; i++) {
        const list = await (
          await page.request.get(base + "/api/alerts?machine_id=" + machine)
        ).json();
        incident = list.find(
          (a) =>
            a.type === scenario &&
            a.active &&
            a.occurrence_count >= 2 &&
            a.last_source === "manual_demo",
        );
        if (incident) break;
        await page.waitForTimeout(1000);
      }
      assert(incident, `Incident répété ${scenario} non regroupé`);
    } else {
      let resolved = false;
      for (let i = 0; i < 20; i++) {
        const list = await (
          await page.request.get(base + "/api/alerts?machine_id=" + machine)
        ).json();
        resolved = list.some(
          (a) =>
            a.type === "stop" &&
            !a.active &&
            a.status === "resolved" &&
            a.resolution_reason === "recovery",
        );
        if (resolved) break;
        await page.waitForTimeout(1000);
      }
      assert(resolved, "Le retour à la normale doit résoudre l'arrêt");
    }
    console.log("PASS scénario réel Kafka → Redis → MongoDB : " + scenario);
  }
  const axisLabels = await page
    .locator(".recharts-cartesian-axis-tick-value")
    .allTextContents();
  assert(
    axisLabels.some((text) => /\d{2}:\d{2}:\d{2}/.test(text)),
    "Horodatage temps réel avec secondes",
  );
  const liveChart = page.locator(".chart").first();
  const chartBox = await liveChart.boundingBox();
  assert(chartBox);
  await liveChart.hover({
    position: {
      x: Math.floor(chartBox.width / 2),
      y: Math.floor(chartBox.height / 2),
    },
  });
  await page.locator(".chart-tooltip").waitFor();
  assert((await page.locator(".chart-tooltip").innerText()).includes("°C"));
  await page.mouse.move(0, 0);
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
  const pipeline = await (
    await page.request.get(base + "/api/pipeline")
  ).json();
  if (pipeline.ml_evaluation) {
    await page
      .getByRole("heading", {
        name: "Évaluation Isolation Forest",
        exact: true,
      })
      .waitFor();
    await page.screenshot({
      path: resolve(captures, "21-ml.png"),
      fullPage: true,
    });
    console.log(
      "PASS interface Isolation Forest et résultats d'évaluation réels",
    );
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
  for (const width of [1440, 1366, 1280, 390]) {
    await page.setViewportSize({ width, height: width === 390 ? 844 : 768 });
    for (const [route, heading] of pages)
      await checkLayout(route, heading, width);
  }
  assert.deepEqual(errors, []);
  console.log(
    "PASS React : 8 pages, actualisation réelle, CRUD ouvrier, affichage mobile et aucune erreur JavaScript",
  );
} finally {
  await browser.close();
}
