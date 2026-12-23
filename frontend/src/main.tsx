import React, { useEffect, useState, useMemo } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  BarChart3,
  Bell,
  Boxes,
  CircuitBoard,
  Factory,
  Gauge,
  LayoutDashboard,
  Menu,
  Plus,
  Search,
  Settings2,
  Thermometer,
  Users,
  X,
  Zap,
  CheckCircle2,
  AlertTriangle,
  CircleStop,
  RefreshCw,
  Pencil,
  Trash2,
  ArrowUpRight,
  Waves,
  Database,
  Radio,
  Clock,
} from "lucide-react";
import {
  AreaChart,
  Area,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  BarChart,
  Bar,
  LineChart,
  Line,
  Legend,
} from "recharts";
import "./style.css";

type Doc = { id: string; [key: string]: any };
type Live = {
  machine: Doc;
  measurement: Doc | null;
  alerts: Doc[];
  state: string;
  ml?: { score: number; anomaly: boolean } | null;
  simulation?: { scenario: string; until: string; requested_at: string } | null;
};
type History = Doc & {
  machine_id: string;
  window_start: string;
  produced: number;
  temperature_avg: number;
  vibration_avg: number;
  speed_avg: number;
  measurement_count: number;
};
type Page =
  | "dashboard"
  | "live"
  | "machines"
  | "workers"
  | "parts"
  | "history"
  | "alerts"
  | "pipeline";
const nav = [
  { id: "dashboard", label: "Vue générale", icon: LayoutDashboard },
  { id: "live", label: "Temps réel", icon: Activity },
  { id: "machines", label: "Machines", icon: Settings2 },
  { id: "workers", label: "Ouvriers", icon: Users },
  { id: "parts", label: "Catalogue pièces", icon: Boxes },
  { id: "history", label: "Historique & analyse", icon: BarChart3 },
  { id: "alerts", label: "Centre d’alertes", icon: Bell },
  { id: "pipeline", label: "Pipeline Big Data", icon: Database },
] as const;
const states: Record<string, string> = {
  running: "En service",
  alert: "En alerte",
  stopped: "Arrêtée",
  offline: "Hors ligne",
  inactive: "Désactivée",
  open: "Ouverte",
  resolved: "Résolue",
  critical: "Critique",
  warning: "Attention",
  up: "Opérationnel",
  down: "Indisponible",
  ml_alert: "Anomalie ML",
  ml_normal: "Normal ML",
};
const scenarios: Record<string, string> = {
  normal: "Normal",
  overheat: "Surchauffe",
  vibration: "Vibration anormale",
  slowdown: "Baisse de production",
  stop: "Arrêt",
  recovery: "Retour à la normale",
};
const fmt = (n: any, d = 0) =>
  n == null
    ? "—"
    : Number(n).toLocaleString("fr-FR", {
        maximumFractionDigits: d,
        minimumFractionDigits: d,
      });
const time = (s: any) =>
  s
    ? new Date(s).toLocaleString("fr-FR", {
        dateStyle: "short",
        timeStyle: "medium",
      })
    : "—";
const short = (s: any) =>
  s
    ? new Date(s).toLocaleTimeString("fr-FR", {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
    : "";
async function request<T>(
  path: string,
  method = "GET",
  body?: unknown,
): Promise<T> {
  const response = await fetch("/api" + path, {
    method,
    headers: body ? { "Content-Type": "application/json" } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!response.ok) {
    const error = await response
      .json()
      .catch(() => ({ detail: response.statusText }));
    throw new Error(
      typeof error.detail === "string"
        ? error.detail
        : JSON.stringify(error.detail),
    );
  }
  return response.json();
}
function useData<T>(url: string, initial: T, interval = 0) {
  const [data, setData] = useState(initial),
    [error, setError] = useState(""),
    [loading, setLoading] = useState(true),
    [version, setVersion] = useState(0);
  useEffect(() => {
    let active = true;
    setLoading(true);
    let busy = false;
    const load = async () => {
      if (busy) return;
      busy = true;
      try {
        const result = await request<T>(url);
        if (active) {
          setData(result);
          setError("");
        }
      } catch (e) {
        if (active) setError((e as Error).message);
      } finally {
        busy = false;
        if (active) setLoading(false);
      }
    };
    void load();
    const timer = interval ? window.setInterval(load, interval) : 0;
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [url, interval, version]);
  return { data, error, loading, refresh: () => setVersion((v) => v + 1) };
}
function Badge({ state }: { state: string }) {
  return (
    <span className={"badge " + state}>
      <i />
      {states[state] || state}
    </span>
  );
}
function Panel({
  title,
  desc,
  children,
  action,
}: {
  title: string;
  desc?: string;
  children: React.ReactNode;
  action?: React.ReactNode;
}) {
  return (
    <section className="panel">
      <div className="panel-head">
        <div>
          <h2>{title}</h2>
          {desc && <p>{desc}</p>}
        </div>
        {action}
      </div>
      {children}
    </section>
  );
}
function Metric({
  label,
  value,
  unit,
  icon: Icon,
  tone = "blue",
  detail,
}: {
  label: string;
  value: any;
  unit?: string;
  icon: any;
  tone?: string;
  detail?: string;
}) {
  return (
    <div className="metric">
      <div className={"metric-icon " + tone}>
        <Icon size={20} />
      </div>
      <span className="metric-label">{label}</span>
      <div className="metric-value">
        {value}
        <small>{unit}</small>
      </div>
      {detail && <div className="metric-detail">{detail}</div>}
    </div>
  );
}
function Notice({
  error,
  loading,
  empty,
}: {
  error?: string;
  loading?: boolean;
  empty?: boolean;
}) {
  return error ? (
    <div className="notice error">
      <AlertTriangle size={18} />
      {error}
    </div>
  ) : loading ? (
    <div className="notice">
      <RefreshCw className="spin" size={17} />
      Chargement des données…
    </div>
  ) : empty ? (
    <div className="notice">Aucune donnée disponible pour cette sélection.</div>
  ) : null;
}
const chartProps = { margin: { top: 7, right: 16, left: 0, bottom: 0 } };
const historyTick = (value: string) =>
  new Date(value).toLocaleString("fr-FR", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });
function ChartTooltip({
  active,
  payload,
  label,
}: {
  active?: boolean;
  payload?: any[];
  label?: any;
}) {
  if (!active || !payload?.length) return null;
  const point = payload[0].payload;
  return (
    <div className="chart-tooltip">
      <strong>{point.timestamp ? time(point.timestamp) : label}</strong>
      {point.machineName && <small>{point.machineName}</small>}
      {payload.map((item) => (
        <div key={item.dataKey} style={{ color: item.color || "#dbe5f5" }}>
          {item.name}{" "}
          <b>
            {fmt(item.value, item.unit?.includes("pièce") ? 0 : 1)} {item.unit}
          </b>
        </div>
      ))}
      {point.count != null && (
        <small>{fmt(point.count)} mesures agrégées</small>
      )}
      {point.measurements != null && (
        <small>
          {fmt(point.measurements)} mesures · {fmt(point.anomalies)} anomalies ·{" "}
          {fmt(point.speed_avg)} tr/min
        </small>
      )}
      {point.speed != null && (
        <small>
          {fmt(point.speed)} tr/min · {fmt(point.rate, 1)} pièces/min ·{" "}
          {scenarios[point.scenario] || ""}
        </small>
      )}
    </div>
  );
}
function productionSeries(items: History[]) {
  const map = new Map<string, any>();
  for (const item of items) {
    const row = map.get(item.window_start) || {
      timestamp: item.window_start,
      production: 0,
      temperature: 0,
      vibration: 0,
      count: 0,
    };
    row.production += item.produced;
    row.temperature += item.temperature_avg * item.measurement_count;
    row.vibration += item.vibration_avg * item.measurement_count;
    row.count += item.measurement_count;
    map.set(item.window_start, row);
  }
  return Array.from(map.values())
    .sort((a, b) => a.timestamp.localeCompare(b.timestamp))
    .map((r) => ({
      ...r,
      temperature: r.count ? r.temperature / r.count : 0,
      vibration: r.count ? r.vibration / r.count : 0,
    }));
}
function ProductionChart({ items }: { items: History[] }) {
  const data = productionSeries(items);
  return data.length ? (
    <div className="chart">
      <ResponsiveContainer>
        <AreaChart data={data} {...chartProps}>
          <defs>
            <linearGradient id="prod" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#33b8ee" stopOpacity={0.4} />
              <stop offset="100%" stopColor="#33b8ee" stopOpacity={0.01} />
            </linearGradient>
          </defs>
          <CartesianGrid
            stroke="#27354a"
            strokeDasharray="4 5"
            vertical={false}
          />
          <XAxis
            dataKey="timestamp"
            tickFormatter={historyTick}
            minTickGap={28}
            stroke="#8da1ba"
            tickLine={false}
          />
          <YAxis
            stroke="#8da1ba"
            tickLine={false}
            allowDecimals={false}
            unit=" p."
            width={66}
          />
          <Tooltip content={<ChartTooltip />} />
          <Area
            isAnimationActive={false}
            type="monotone"
            name="Pièces produites"
            unit="pièces"
            dataKey="production"
            stroke="#37b8ec"
            strokeWidth={2}
            fill="url(#prod)"
          />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  ) : (
    <Notice empty />
  );
}
function AlertsTable({
  alerts,
  onResolve,
}: {
  alerts: Doc[];
  onResolve?: (id: string) => void;
}) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Incident</th>
            <th>Machine</th>
            <th>Gravité</th>
            <th className="occurrence-column">Occurrences</th>
            <th>Première / dernière détection</th>
            <th>Statut</th>
            {onResolve && <th>Action</th>}
          </tr>
        </thead>
        <tbody>
          {alerts.map((a) => (
            <tr key={a.id}>
              <td>
                <strong>{a.message}</strong>
                <small>{scenarios[a.scenario] || a.scenario}</small>
              </td>
              <td>
                <strong>{a.machine_name || a.machine_id}</strong>
                <small className="mono">{a.machine_id}</small>
              </td>
              <td>
                <Badge state={a.severity} />
              </td>
              <td>
                <strong>{fmt(a.occurrence_count ?? 1)}</strong>
              </td>
              <td>
                {time(a.first_detected_at || a.timestamp)}
                <small>{time(a.last_detected_at || a.timestamp)}</small>
              </td>
              <td>
                <Badge state={a.status} />
                {a.legacy_grouped && <small>Historique regroupé</small>}
                {a.active && a.status === "open" && (
                  <small>Condition active</small>
                )}
                {a.active && a.status === "resolved" && (
                  <small>Condition encore présente</small>
                )}
                {a.resolved_at && (
                  <small>
                    {a.resolution_reason === "recovery"
                      ? "Retour normal"
                      : "Résolution"}{" "}
                    · {time(a.resolved_at)}
                  </small>
                )}
              </td>
              {onResolve && (
                <td>
                  {a.status === "open" && (
                    <button
                      className="button small"
                      onClick={() => onResolve(a.id)}
                    >
                      <CheckCircle2 size={15} />
                      Résoudre
                    </button>
                  )}
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
      {!alerts.length && <Notice empty />}
    </div>
  );
}
function Dashboard() {
  const live = useData<Live[]>("/live", [], 2000),
    hist = useData<History[]>("/history?limit=500", [], 10000),
    stats = useData<any>("/stats", null, 10000),
    alerts = useData<Doc[]>("/alerts?limit=6", [], 5000);
  const items = live.data;
  const valid = items.filter(
    (x) => x.measurement && ["running", "alert", "stopped"].includes(x.state),
  );
  const temps = valid.map((x) => x.measurement!.temperature);
  const running = items.filter((x) => x.state === "running").length,
    alarm = items.filter((x) => x.state === "alert").length,
    stop = items.filter((x) => x.state === "stopped").length;
  return (
    <>
      <Notice error={live.error || hist.error || stats.error || alerts.error} />
      <div className="metrics">
        <Metric
          label="Machines enregistrées"
          value={items.length}
          icon={Factory}
          detail="Parc industriel"
        />
        <Metric
          label="En fonctionnement"
          value={running}
          icon={Activity}
          tone="green"
        />
        <Metric
          label="Machines en alerte"
          value={alarm}
          icon={AlertTriangle}
          tone="orange"
        />
        <Metric
          label="Machines arrêtées"
          value={stop}
          icon={CircleStop}
          tone="red"
        />
      </div>
      <div className="metrics secondary">
        <Metric
          label="Production · 24 h"
          value={fmt(stats.data?.produced)}
          unit="pièces"
          icon={Boxes}
          detail="Agrégation MongoDB"
        />
        <Metric
          label="Température moyenne"
          value={fmt(
            temps.length
              ? temps.reduce((a, b) => a + b, 0) / temps.length
              : null,
            1,
          )}
          unit="°C"
          icon={Thermometer}
          tone="orange"
          detail="Mesures actives Redis"
        />
        <Metric
          label="Cadence actuelle"
          value={fmt(
            valid.reduce((a, x) => a + x.measurement!.parts_per_minute, 0),
            1,
          )}
          unit="pièces/min"
          icon={Gauge}
          tone="green"
        />
      </div>
      <div className="split">
        <Panel
          title="Évolution de la production"
          desc="Dernières fenêtres agrégées"
        >
          <ProductionChart items={hist.data} />
        </Panel>
        <Panel title="État du parc" desc="Actualisation toutes les 2 secondes">
          <div className="fleet">
            {[
              { s: "running", n: running },
              { s: "alert", n: alarm },
              { s: "stopped", n: stop },
              {
                s: "offline",
                n: items.filter((x) =>
                  ["offline", "inactive"].includes(x.state),
                ).length,
              },
            ].map((x) => (
              <div className="fleet-row" key={x.s}>
                <Badge state={x.s} />
                <b>{x.n}</b>
                <div className="track">
                  <div
                    className={x.s}
                    style={{
                      width:
                        (items.length ? (x.n / items.length) * 100 : 0) + "%",
                    }}
                  />
                </div>
              </div>
            ))}
          </div>
        </Panel>
      </div>
      <Panel
        title="Dernières alertes"
        desc="Incidents historisés dans MongoDB"
        action={
          <a className="link" href="#alerts">
            Toutes les alertes <ArrowUpRight size={15} />
          </a>
        }
      >
        <AlertsTable alerts={alerts.data} />
      </Panel>
    </>
  );
}
function LivePage() {
  const { data, error, loading } = useData<Live[]>("/live", [], 2000);
  const [search, setSearch] = useState(""),
    [selected, setSelected] = useState(""),
    [points, setPoints] = useState<any[]>([]);
  const [scenario, setScenario] = useState("overheat"),
    [duration, setDuration] = useState(30),
    [commandError, setCommandError] = useState(""),
    [commandNotice, setCommandNotice] = useState(""),
    [sending, setSending] = useState(false);
  const current = data.find(
    (x) => x.machine.id === (selected || data[0]?.machine.id),
  );
  const event = current?.measurement;
  useEffect(() => {
    setPoints([]);
  }, [selected]);
  useEffect(() => {
    if (event)
      setPoints((old) =>
        old.some((p) => p.id === event.event_id)
          ? old
          : [
              ...old,
              {
                id: event.event_id,
                timestamp: event.timestamp,
                machineName: current?.machine.name,
                temperature: event.temperature,
                vibration: event.vibration,
                speed: event.speed,
                rate: event.parts_per_minute,
                scenario: event.scenario,
              },
            ].slice(-30),
      );
  }, [event?.event_id]);
  async function triggerSimulation() {
    if (!current?.machine.active) return;
    setSending(true);
    setCommandError("");
    setCommandNotice("");
    try {
      const result = await request<any>(
        "/simulation/" + encodeURIComponent(current.machine.id),
        "POST",
        { scenario, duration_seconds: duration },
      );
      setCommandNotice(
        "Commande reçue pour " +
          current.machine.name +
          " jusqu’à " +
          short(result.until) +
          ". Attente des prochaines mesures Kafka.",
      );
    } catch (error) {
      setCommandError((error as Error).message);
    } finally {
      setSending(false);
    }
  }
  return (
    <>
      <Notice error={error} loading={loading} />
      <Panel
        title="Pilotage de la simulation"
        desc="La commande est lue par le simulateur, puis les mesures sont envoyées à Kafka."
      >
        <div className="simulation-controls">
          <label>
            Machine à piloter
            <select
              aria-label="Machine à piloter"
              value={selected || data[0]?.machine.id || ""}
              onChange={(e) => setSelected(e.target.value)}
            >
              {data.map((x) => (
                <option key={x.machine.id} value={x.machine.id}>
                  {x.machine.name}
                  {x.machine.active ? "" : " (désactivée)"}
                </option>
              ))}
            </select>
          </label>
          <label>
            Scénario
            <select
              aria-label="Scénario de simulation"
              value={scenario}
              onChange={(e) => setScenario(e.target.value)}
            >
              <option value="overheat">Surchauffe</option>
              <option value="vibration">Vibration anormale</option>
              <option value="stop">Arrêt machine</option>
              <option value="recovery">Retour à la normale</option>
              <option value="slowdown">Baisse de production</option>
            </select>
          </label>
          <label>
            Durée (secondes)
            <select
              aria-label="Durée (secondes)"
              value={duration}
              onChange={(e) => setDuration(Number(e.target.value))}
            >
              <option value={10}>10 s</option>
              <option value={30}>30 s</option>
              <option value={60}>60 s</option>
              <option value={120}>120 s</option>
            </select>
          </label>
          <button
            className="button primary"
            disabled={sending || !current?.machine.active}
            onClick={triggerSimulation}
          >
            {sending ? "Envoi…" : "Déclencher"}
          </button>
        </div>
        <Notice error={commandError} />
        {commandNotice && (
          <p className="simulation-feedback" role="status">
            {commandNotice}
          </p>
        )}
        <p className="metric-detail">
          {current?.simulation
            ? "Commande active · " +
              scenarios[current.simulation.scenario] +
              " jusqu’à " +
              short(current.simulation.until)
            : "Mode automatique"}{" "}
          · Dernière mesure reçue{" "}
          {event
            ? scenarios[event.scenario] + " à " + short(event.timestamp)
            : "—"}
        </p>
      </Panel>
      <Panel
        title={
          "Courbes en direct" + (current ? " · " + current.machine.name : "")
        }
        desc="Dernières 30 mesures reçues pendant cette session"
        action={
          <select
            aria-label="Machine du graphique"
            value={selected || data[0]?.machine.id || ""}
            onChange={(e) => setSelected(e.target.value)}
          >
            {data.map((x) => (
              <option key={x.machine.id} value={x.machine.id}>
                {x.machine.name}
              </option>
            ))}
          </select>
        }
      >
        <div className="chart">
          <ResponsiveContainer>
            <LineChart data={points} {...chartProps}>
              <CartesianGrid stroke="#27354a" strokeDasharray="4 5" />
              <XAxis
                dataKey="timestamp"
                tickFormatter={short}
                minTickGap={24}
                stroke="#8da1ba"
              />
              <YAxis yAxisId="temp" stroke="#f8ae60" unit=" °C" width={62} />
              <YAxis
                yAxisId="vib"
                orientation="right"
                stroke="#36d5ac"
                unit=" mm/s"
                width={75}
              />
              <Tooltip content={<ChartTooltip />} />
              <Legend />
              <Line
                isAnimationActive={false}
                yAxisId="temp"
                type="monotone"
                dataKey="temperature"
                name="Température"
                unit="°C"
                stroke="#f8ae60"
                dot={false}
              />
              <Line
                isAnimationActive={false}
                yAxisId="vib"
                type="monotone"
                dataKey="vibration"
                name="Vibration"
                unit="mm/s"
                stroke="#36d5ac"
                dot={false}
              />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </Panel>
      <Panel
        title="Machines connectées"
        action={
          <div className="search">
            <Search size={17} />
            <input
              placeholder="Rechercher…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
        }
      >
        <div className="machine-grid">
          {data
            .filter((x) =>
              (x.machine.name + " " + x.machine.id + " " + x.machine.zone)
                .toLowerCase()
                .includes(search.toLowerCase()),
            )
            .map((x) => (
              <button
                key={x.machine.id}
                data-event-id={x.measurement?.event_id || ""}
                className={
                  "machine-card " +
                  (x.machine.id === current?.machine.id ? "selected" : "")
                }
                onClick={() => setSelected(x.machine.id)}
              >
                <div className="machine-head">
                  <div className="machine-symbol">
                    <Factory size={20} />
                  </div>
                  <div>
                    <strong>{x.machine.name}</strong>
                    <small>
                      {x.machine.id} · {x.machine.zone}
                    </small>
                  </div>
                  <Badge state={x.state} />
                </div>
                <div className="measure-grid">
                  <span>
                    <Thermometer size={16} />
                    Température<b>{fmt(x.measurement?.temperature, 1)} °C</b>
                  </span>
                  <span>
                    <Waves size={16} />
                    Vibration<b>{fmt(x.measurement?.vibration, 1)} mm/s</b>
                  </span>
                  <span>
                    <Gauge size={16} />
                    Vitesse<b>{fmt(x.measurement?.speed)} tr/min</b>
                  </span>
                  <span>
                    <Zap size={16} />
                    Énergie<b>{fmt(x.measurement?.energy, 1)} kW</b>
                  </span>
                </div>
                <div className="machine-foot">
                  <span>
                    {fmt(x.measurement?.parts_per_minute, 1)} pièces/min
                  </span>
                  <span>
                    {x.alerts.map((a) => a.message).join(" · ") ||
                      "Aucune alerte"}
                  </span>
                </div>
                <small className="machine-timestamp">
                  Dernière mesure ·{" "}
                  {short(x.measurement?.timestamp) || "En attente"}
                </small>
                {x.measurement?.source === "manual_demo" && (
                  <div className="machine-foot">
                    Simulation manuelle · {scenarios[x.measurement.scenario]}
                  </div>
                )}
                {x.ml && (
                  <div className="machine-foot">
                    <span>Isolation Forest · {fmt(x.ml.score, 3)}</span>
                    <Badge state={x.ml.anomaly ? "ml_alert" : "ml_normal"} />
                  </div>
                )}
              </button>
            ))}
        </div>
      </Panel>
    </>
  );
}
const defaults: Record<string, any> = {
  machines: {
    name: "",
    type: "Moteur",
    zone: "Atelier A",
    worker_id: null,
    part_id: null,
    active: true,
    nominal_speed: 1200,
    nominal_production: 36,
    thresholds: { temperature: 85, vibration: 6, minimum_production: 12 },
  },
  workers: {
    name: "",
    role: "Technicien",
    shift: "Matin",
    email: "",
    active: true,
  },
  parts: { name: "", reference: "", stock: 0, description: "" },
};
function Catalog({ kind }: { kind: "machines" | "workers" | "parts" }) {
  const { data, error, loading, refresh } = useData<Doc[]>("/" + kind, []);
  const workers = useData<Doc[]>("/workers", []),
    parts = useData<Doc[]>("/parts", []);
  const machines = useData<Doc[]>("/machines", []);
  const [search, setSearch] = useState(""),
    [form, setForm] = useState<Doc | null>(null),
    [failure, setFailure] = useState(""),
    [saving, setSaving] = useState(false);
  const label =
    kind === "machines" ? "machine" : kind === "workers" ? "ouvrier" : "pièce";
  const edit = (doc?: Doc) => {
    setFailure("");
    setForm(doc ? { ...doc } : structuredClone({ id: "", ...defaults[kind] }));
  };
  const save = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!form) return;
    setSaving(true);
    setFailure("");
    try {
      const { id, simulated, ...payload } = form;
      await request(
        "/" + kind + (id ? "/" + id : ""),
        id ? "PUT" : "POST",
        payload,
      );
      setForm(null);
      refresh();
    } catch (e) {
      setFailure((e as Error).message);
    } finally {
      setSaving(false);
    }
  };
  const remove = async (id: string) => {
    if (!window.confirm("Supprimer cet élément du catalogue ?")) return;
    try {
      await request("/" + kind + "/" + id, "DELETE");
      refresh();
      setFailure("");
    } catch (e) {
      setFailure((e as Error).message);
    }
  };
  const set = (key: string, value: any) =>
    setForm((f) => (f ? { ...f, [key]: value } : null));
  const field = (key: string, title: string, type = "text") => (
    <label>
      {title}
      <input
        required={key !== "email" && key !== "description"}
        type={type}
        min={type === "number" ? 0 : undefined}
        step={type === "number" ? "any" : undefined}
        value={form?.[key] ?? ""}
        onChange={(e) =>
          set(key, type === "number" ? Number(e.target.value) : e.target.value)
        }
      />
    </label>
  );
  const select = (
    key: string,
    title: string,
    options: { value: string; label: string }[],
    nullable = false,
  ) => (
    <label>
      {title}
      <select
        value={form?.[key] || ""}
        onChange={(e) => set(key, e.target.value || null)}
      >
        {nullable && <option value="">Non associé</option>}
        {options.map((o) => (
          <option key={o.value} value={o.value}>
            {o.label}
          </option>
        ))}
      </select>
    </label>
  );
  return (
    <>
      <Notice error={error || (!form ? failure : "")} loading={loading} />
      <Panel
        title={
          kind === "machines"
            ? "Parc industriel"
            : kind === "workers"
              ? "Équipe de production"
              : "Catalogue de production"
        }
        desc={data.length + " éléments enregistrés"}
        action={
          <button className="button primary" onClick={() => edit()}>
            <Plus size={18} />
            Ajouter {label}
          </button>
        }
      >
        <div className="toolbar">
          <div className="search">
            <Search size={17} />
            <input
              placeholder="Rechercher dans le catalogue…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Identifiant / nom</th>
                {kind === "machines" ? (
                  <>
                    <th>Type</th>
                    <th>Zone</th>
                    <th>Ouvrier / pièce</th>
                    <th>Seuils</th>
                  </>
                ) : kind === "workers" ? (
                  <>
                    <th>Fonction</th>
                    <th>Équipe</th>
                    <th>Contact</th>
                    <th>Machines affectées</th>
                  </>
                ) : (
                  <>
                    <th>Référence</th>
                    <th>Stock disponible</th>
                    <th>Machines affectées</th>
                    <th>Cadence nominale</th>
                    <th>Description</th>
                  </>
                )}
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {data
                .filter((d) =>
                  JSON.stringify(d)
                    .toLowerCase()
                    .includes(search.toLowerCase()),
                )
                .map((d) => (
                  <tr key={d.id}>
                    <td>
                      <strong>{d.name}</strong>
                      <small className="mono">{d.id}</small>
                    </td>
                    {kind === "machines" ? (
                      <>
                        <td>{d.type}</td>
                        <td>{d.zone}</td>
                        <td>
                          {workers.data.find((w) => w.id === d.worker_id)
                            ?.name || "—"}
                          <small>
                            {parts.data.find((p) => p.id === d.part_id)?.name ||
                              "—"}
                          </small>
                        </td>
                        <td>
                          {d.thresholds.temperature} °C ·{" "}
                          {d.thresholds.vibration} mm/s
                        </td>
                      </>
                    ) : kind === "workers" ? (
                      <>
                        <td>{d.role}</td>
                        <td>{d.shift}</td>
                        <td>{d.email || "—"}</td>
                        <td>
                          {machines.data
                            .filter((m) => m.worker_id === d.id)
                            .map((m) => m.name)
                            .join(", ") || "—"}
                        </td>
                      </>
                    ) : (
                      <>
                        <td>{d.reference}</td>
                        <td>{fmt(d.stock)}</td>
                        <td>
                          {
                            machines.data.filter((m) => m.part_id === d.id)
                              .length
                          }
                        </td>
                        <td>
                          {fmt(
                            machines.data
                              .filter((m) => m.part_id === d.id && m.active)
                              .reduce(
                                (sum, m) => sum + m.nominal_production,
                                0,
                              ),
                          )}{" "}
                          pièces/min
                        </td>
                        <td>{d.description}</td>
                      </>
                    )}
                    <td>
                      <div className="row-actions">
                        {kind === "machines" && (
                          <a
                            className="icon-button"
                            title="Historique"
                            href={
                              "#history?machine=" + encodeURIComponent(d.id)
                            }
                          >
                            <BarChart3 size={17} />
                          </a>
                        )}
                        <button
                          className="icon-button"
                          title="Modifier"
                          onClick={() => edit(d)}
                        >
                          <Pencil size={17} />
                        </button>
                        <button
                          className="icon-button danger"
                          title="Supprimer"
                          onClick={() => remove(d.id)}
                        >
                          <Trash2 size={17} />
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
      </Panel>
      {form && (
        <div className="overlay" onClick={() => setForm(null)}>
          <form
            className="modal"
            onClick={(e) => e.stopPropagation()}
            onSubmit={save}
          >
            <div className="panel-head">
              <h2>
                {form.id ? "Modifier" : "Ajouter"} {label}
              </h2>
              <button
                type="button"
                className="icon-button"
                onClick={() => setForm(null)}
              >
                <X />
              </button>
            </div>
            <Notice error={failure} />
            <div className="form-grid">
              {field("name", "Nom")}
              {kind === "machines" ? (
                <>
                  {select(
                    "type",
                    "Type",
                    [
                      "Moteur",
                      "Pompe",
                      "Convoyeur",
                      "Compresseur",
                      "Production",
                    ].map((x) => ({ value: x, label: x })),
                  )}
                  {field("zone", "Zone")}
                  {select(
                    "worker_id",
                    "Ouvrier",
                    workers.data.map((w) => ({ value: w.id, label: w.name })),
                    true,
                  )}
                  {select(
                    "part_id",
                    "Pièce",
                    parts.data.map((p) => ({ value: p.id, label: p.name })),
                    true,
                  )}
                  {field("nominal_speed", "Vitesse nominale", "number")}
                  {field(
                    "nominal_production",
                    "Production nominale / min",
                    "number",
                  )}
                  {Object.entries({
                    temperature: "Seuil température °C",
                    vibration: "Seuil vibration mm/s",
                    minimum_production: "Production minimale / min",
                  }).map(([key, title]) => (
                    <label key={key}>
                      {title}
                      <input
                        type="number"
                        step="any"
                        min="0"
                        required
                        value={form.thresholds[key]}
                        onChange={(e) =>
                          set("thresholds", {
                            ...form.thresholds,
                            [key]: Number(e.target.value),
                          })
                        }
                      />
                    </label>
                  ))}
                </>
              ) : kind === "workers" ? (
                <>
                  {field("role", "Fonction")}
                  {select(
                    "shift",
                    "Équipe",
                    ["Matin", "Après-midi", "Nuit"].map((x) => ({
                      value: x,
                      label: x,
                    })),
                  )}
                  {field("email", "Courriel", "email")}
                </>
              ) : (
                <>
                  {field("reference", "Référence")}
                  {field("stock", "Quantité disponible", "number")}
                  {field("description", "Description")}
                </>
              )}
              {kind !== "parts" && (
                <label className="checkbox">
                  <input
                    type="checkbox"
                    checked={form.active}
                    onChange={(e) => set("active", e.target.checked)}
                  />
                  Actif
                </label>
              )}
            </div>
            <div className="modal-actions">
              <button
                type="button"
                className="button"
                onClick={() => setForm(null)}
              >
                Annuler
              </button>
              <button className="button primary" disabled={saving}>
                {saving ? "Enregistrement…" : "Enregistrer"}
              </button>
            </div>
          </form>
        </div>
      )}
    </>
  );
}
function HistoryPage() {
  const initial =
    new URLSearchParams(location.hash.split("?")[1] || "").get("machine") || "";
  const [machine, setMachine] = useState(initial),
    [hours, setHours] = useState("24");
  const machines = useData<Doc[]>("/machines", []);
  const start = useMemo(
    () => new Date(Date.now() - Number(hours) * 3600000).toISOString(),
    [hours],
  );
  const q =
    "?start=" +
    encodeURIComponent(start) +
    (machine ? "&machine_id=" + encodeURIComponent(machine) : "");
  const hist = useData<History[]>("/history" + q, [], 10000),
    stats = useData<any>("/stats" + q, null, 10000);
  return (
    <>
      <Notice error={hist.error || stats.error} />
      <div className="filters">
        <label>
          Machine
          <select value={machine} onChange={(e) => setMachine(e.target.value)}>
            <option value="">Toutes les machines</option>
            {machines.data.map((m) => (
              <option value={m.id} key={m.id}>
                {m.name}
              </option>
            ))}
          </select>
        </label>
        <label>
          Période
          <select value={hours} onChange={(e) => setHours(e.target.value)}>
            <option value="1">Dernière heure</option>
            <option value="6">6 heures</option>
            <option value="24">24 heures</option>
            <option value="168">7 jours</option>
          </select>
        </label>
      </div>
      <div className="metrics secondary">
        <Metric
          label="Pièces produites"
          value={fmt(stats.data?.produced)}
          icon={Boxes}
        />
        <Metric
          label="Mesures agrégées"
          value={fmt(stats.data?.measurements)}
          icon={Activity}
          tone="green"
        />
        <Metric
          label="Anomalies"
          value={fmt(stats.data?.anomalies)}
          icon={AlertTriangle}
          tone="orange"
        />
      </div>
      <div className="split equal">
        <Panel title="Production dans le temps">
          <ProductionChart items={hist.data} />
        </Panel>
        <Panel title="Performance par machine">
          <div
            className="chart"
            style={{
              height: Math.min(
                620,
                Math.max(260, (stats.data?.machines?.length || 0) * 30 + 40),
              ),
            }}
          >
            <ResponsiveContainer>
              <BarChart
                layout="vertical"
                data={[...(stats.data?.machines || [])]
                  .sort((a, b) => b.produced - a.produced)
                  .map((m: any) => ({
                    ...m,
                    name:
                      machines.data.find((x) => x.id === m.machine_id)?.name ||
                      m.machine_name ||
                      m.machine_id,
                  }))}
                {...chartProps}
              >
                <CartesianGrid stroke="#27354a" horizontal={false} />
                <XAxis type="number" stroke="#8da1ba" unit=" p." />
                <YAxis
                  type="category"
                  dataKey="name"
                  width={118}
                  stroke="#8da1ba"
                  tick={{ fontSize: 11 }}
                  tickFormatter={(name: string) =>
                    name.length > 18 ? name.slice(0, 17) + "…" : name
                  }
                />
                <Tooltip content={<ChartTooltip />} />
                <Bar
                  isAnimationActive={false}
                  dataKey="produced"
                  name="Production"
                  unit="pièces"
                  fill="#32c6a0"
                  radius={[0, 5, 5, 0]}
                />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </Panel>
      </div>
      <Panel
        title="Température et vibrations"
        desc="Moyennes pondérées par le nombre de mesures de chaque fenêtre"
      >
        {hist.data.length ? (
          <div className="chart">
            <ResponsiveContainer>
              <LineChart data={productionSeries(hist.data)} {...chartProps}>
                <CartesianGrid stroke="#27354a" strokeDasharray="4 5" />
                <XAxis
                  dataKey="timestamp"
                  tickFormatter={historyTick}
                  minTickGap={28}
                  stroke="#8da1ba"
                />
                <YAxis yAxisId="temp" stroke="#f8ae60" unit=" °C" width={62} />
                <YAxis
                  yAxisId="vib"
                  orientation="right"
                  stroke="#36d5ac"
                  unit=" mm/s"
                  width={75}
                />
                <Tooltip content={<ChartTooltip />} />
                <Legend />
                <Line
                  yAxisId="temp"
                  type="monotone"
                  dataKey="temperature"
                  name="Température"
                  unit="°C"
                  stroke="#f8ae60"
                  dot={false}
                  isAnimationActive={false}
                />
                <Line
                  yAxisId="vib"
                  type="monotone"
                  dataKey="vibration"
                  name="Vibration"
                  unit="mm/s"
                  stroke="#36d5ac"
                  dot={false}
                  isAnimationActive={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>
        ) : (
          <Notice empty />
        )}
      </Panel>
      {stats.data?.ml_measurements > 0 && (
        <Panel
          title="Comparaison des détections"
          desc="Même ensemble de mesures évaluées par Isolation Forest et par seuils"
        >
          <div className="metrics secondary">
            <Metric
              label="Mesures évaluées"
              value={fmt(stats.data.ml_measurements)}
              icon={Activity}
            />
            <Metric
              label="Alertes par seuils"
              value={fmt(stats.data.threshold_anomalies_scored)}
              icon={AlertTriangle}
              tone="orange"
            />
            <Metric
              label="Anomalies Isolation Forest"
              value={fmt(stats.data.ml_anomalies)}
              icon={CircuitBoard}
              tone="blue"
            />
          </div>
        </Panel>
      )}
      <Panel
        title="Fenêtres agrégées"
        desc="Températures, vibrations et cadences moyennes"
      >
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Fenêtre</th>
                <th>Machine</th>
                <th>Temp. moy. / min. / max.</th>
                <th>Vib. moy. / max. (mm/s)</th>
                <th>Vitesse moy. (tr/min)</th>
                <th>Pièces</th>
                <th>Mesures</th>
                <th>Anomalies</th>
              </tr>
            </thead>
            <tbody>
              {[...hist.data].reverse().map((h) => (
                <tr key={h.id}>
                  <td>{time(h.window_start)}</td>
                  <td>
                    <strong>
                      {machines.data.find((m) => m.id === h.machine_id)?.name ||
                        h.machine_name ||
                        h.machine_id}
                    </strong>
                    <small className="mono">{h.machine_id}</small>
                  </td>
                  <td>
                    {fmt(h.temperature_avg, 1)} / {fmt(h.temperature_min, 1)} /{" "}
                    {fmt(h.temperature_max, 1)} °C
                  </td>
                  <td>
                    {fmt(h.vibration_avg, 1)} / {fmt(h.vibration_max, 1)}
                  </td>
                  <td>{fmt(h.speed_avg)}</td>
                  <td>{h.produced}</td>
                  <td>{h.measurement_count}</td>
                  <td>{h.anomaly_count}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {!hist.data.length && <Notice empty />}
        </div>
      </Panel>
    </>
  );
}
function AlertsPage() {
  const [status, setStatus] = useState(""),
    [severity, setSeverity] = useState(""),
    [machine, setMachine] = useState(""),
    [failure, setFailure] = useState(""),
    [condition, setCondition] = useState("");
  const machines = useData<Doc[]>("/machines", []);
  const q = new URLSearchParams({ limit: "500" });
  if (status) q.set("status", status);
  if (severity) q.set("severity", severity);
  if (machine) q.set("machine_id", machine);
  if (condition) q.set("active", condition);
  const alerts = useData<Doc[]>("/alerts?" + q, [], 3000);
  async function resolve(id: string) {
    try {
      await request("/alerts/" + id + "/resolve", "PATCH");
      alerts.refresh();
      setFailure("");
    } catch (e) {
      setFailure((e as Error).message);
    }
  }
  return (
    <>
      <Notice error={alerts.error || failure} />
      <div className="filters">
        <label>
          Condition
          <select
            value={condition}
            onChange={(e) => setCondition(e.target.value)}
          >
            <option value="">Toutes</option>
            <option value="true">Incidents actifs</option>
            <option value="false">Clôturés / historiques</option>
          </select>
        </label>
        <label>
          Gravité
          <select
            value={severity}
            onChange={(e) => setSeverity(e.target.value)}
          >
            <option value="">Toutes</option>
            <option value="critical">Critique</option>
            <option value="warning">Attention</option>
          </select>
        </label>
        <label>
          Statut
          <select value={status} onChange={(e) => setStatus(e.target.value)}>
            <option value="">Tous</option>
            <option value="open">Ouvertes</option>
            <option value="resolved">Résolues</option>
          </select>
        </label>
        <label>
          Machine
          <select value={machine} onChange={(e) => setMachine(e.target.value)}>
            <option value="">Toutes</option>
            {machines.data.map((m) => (
              <option value={m.id} key={m.id}>
                {m.name}
              </option>
            ))}
          </select>
        </label>
      </div>
      <Panel
        title="Journal des incidents"
        desc="Dernières 24 heures · une ligne par épisode et type d’anomalie"
      >
        <AlertsTable alerts={alerts.data} onResolve={resolve} />
      </Panel>
    </>
  );
}
function Pipeline() {
  const { data: p, error, loading } = useData<any>("/pipeline", null, 5000);
  return (
    <>
      <Notice error={error} loading={loading} />
      <div className="service-grid">
        {["kafka", "redis", "mongo"].map((name, i) => (
          <div className="service-card" key={name}>
            <div className="service-icon">
              {i === 0 ? <Radio /> : i === 1 ? <Zap /> : <Database />}
            </div>
            <div>
              <h3>{["Apache Kafka", "Redis Streams", "MongoDB"][i]}</h3>
              <p>
                {
                  [
                    "Transport des événements",
                    "Flux et état instantané",
                    "Historisation",
                  ][i]
                }
              </p>
              <Badge state={p?.services?.[name]?.status || "offline"} />
            </div>
            <div className="service-time">
              {fmt(p?.services?.[name]?.check_ms, 1)} ms
            </div>
          </div>
        ))}
      </div>
      <div className="metrics">
        <Metric
          label="Événements du simulateur"
          value={fmt(p?.produced)}
          icon={Radio}
          detail="Livraisons Kafka confirmées"
        />
        <Metric
          label="Événements consommés"
          value={fmt(p?.consumed)}
          icon={Database}
          tone="green"
          detail="Événements uniques acceptés"
        />
        <Metric
          label="Débit · 60 s"
          value={fmt(p?.messages_per_second, 2)}
          unit="msg/s"
          icon={Activity}
          detail="60 secondes complètes · entrées uniques"
        />
        <Metric
          label="Latence Redis · 60 s"
          value={fmt(p?.latency_recent_ms, 1)}
          unit="ms"
          icon={Clock}
          tone="orange"
          detail={
            fmt(p?.latency_recent_samples) + " mesures · génération → Redis"
          }
        />
      </div>
      <Panel
        title="Cohérence des compteurs"
        desc="Positions Kafka, mesures Redis et agrégats MongoDB lus au même rafraîchissement."
      >
        <div className="metrics secondary">
          <Metric
            label="Offsets de fin Kafka"
            value={fmt(p?.kafka?.end_offsets)}
            icon={Radio}
            detail="Positions des 3 partitions"
          />
          <Metric
            label="Offsets confirmés Kafka"
            value={fmt(p?.kafka?.committed_offsets)}
            icon={Activity}
            detail={"Retard : " + fmt(p?.kafka?.lag)}
          />
          <Metric
            label="Mesures agrégées MongoDB"
            value={fmt(p?.mongo?.measurements)}
            icon={Database}
            detail={fmt(p?.mongo?.windows) + " fenêtres"}
          />
          <Metric
            label="Écart Redis − MongoDB"
            value={fmt(p?.redis_mongo_difference)}
            icon={Clock}
            detail="Instantané, peut varier pendant une écriture"
          />
        </div>
        <p className="metric-detail">
          Le compteur du simulateur couvre les livraisons qu’il confirme. Redis
          compte aussi les événements des tests, du banc de charge et des
          injections manuelles. Les offsets Kafka incluent les doublons et les
          messages invalides. Écart instantané Kafka confirmé − Redis accepté :{" "}
          {fmt(p?.kafka_redis_difference)}.
        </p>
        <p className="metric-detail">
          MongoDB : {fmt(p?.mongo?.incidents)} incidents représentant{" "}
          {fmt(p?.mongo?.occurrences)} occurrences · {fmt(p?.mongo?.active)}{" "}
          conditions actives · {fmt(p?.mongo?.legacy_archived)} anciennes
          alertes archivées.
        </p>
        <div className="table-wrap audit-table">
          <table>
            <thead>
              <tr>
                <th>Partition</th>
                <th>Début retenu</th>
                <th>Fin</th>
                <th>Confirmé</th>
                <th>Retard</th>
              </tr>
            </thead>
            <tbody>
              {(p?.kafka?.partitions || []).map((row: any) => (
                <tr key={row.partition}>
                  <td>{row.partition}</td>
                  <td>{fmt(row.low)}</td>
                  <td>{fmt(row.end)}</td>
                  <td>{fmt(row.committed)}</td>
                  <td>{fmt(row.lag)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Panel>
      <Panel
        title="Origine et traitement des messages"
        desc={
          p?.audit?.started_at
            ? "Traçabilité depuis le " + time(p.audit.started_at)
            : "En attente du premier événement audité"
        }
      >
        <div className="metrics secondary">
          <Metric
            label="Acceptés depuis l’audit"
            value={fmt(p?.audit?.accepted)}
            icon={Activity}
            tone="green"
          />
          <Metric
            label="Doublons écartés"
            value={fmt(p?.audit?.duplicates)}
            icon={Database}
          />
          <Metric
            label="Invalides détectés"
            value={fmt(p?.audit?.invalid)}
            icon={AlertTriangle}
            tone="orange"
          />
          <Metric
            label="Messages traités"
            value={fmt(p?.audit?.handled)}
            icon={Radio}
            detail="Acceptés + doublons + invalides"
          />
        </div>
        <div className="audit-source-list">
          {Object.entries({
            simulator: "Simulateur de fond / CLI",
            manual_demo: "Pilotage manuel",
            benchmark: "Tests de charge",
            integration_test: "Tests d’intégration",
            recovery_test: "Tests de reprise",
            legacy_unspecified: "Source ancienne non renseignée",
          }).map(([key, label]) => (
            <div key={key}>
              <span>{label}</span>
              <strong>{fmt(p?.audit?.accepted_by_source?.[key] ?? 0)}</strong>
            </div>
          ))}
          <div>
            <span>Acceptés avant l’instrumentation</span>
            <strong>{fmt(p?.audit?.historical_accepted)}</strong>
          </div>
        </div>
        <p className="metric-detail">
          Latence depuis l’audit {fmt(p?.latency_ms, 1)} ms (
          {fmt(p?.audit?.latency_samples)} mesures). Les{" "}
          {fmt(p?.audit?.clock_skew)} horodatages incohérents éventuels sont
          exclus des moyennes.
        </p>
        <div className="table-wrap audit-table">
          <table>
            <thead>
              <tr>
                <th>Diagnostic récent</th>
                <th>Partition / offset</th>
                <th>Origine</th>
                <th>Contenu</th>
              </tr>
            </thead>
            <tbody>
              {(p?.diagnostics || []).map((d: any) => (
                <tr key={d.id}>
                  <td>
                    {time(d.received_at)}
                    <small title={d.error}>{d.error?.split("\n")[0]}</small>
                  </td>
                  <td>
                    {d.partition} / {d.offset}
                  </td>
                  <td>
                    {d.source === "integration_test"
                      ? "Test d’intégration"
                      : d.matches_test_payload
                        ? "Format du test historique"
                        : d.source}
                  </td>
                  <td>
                    <code>{d.payload}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <Notice empty={!p?.diagnostics?.length} />
        </div>
      </Panel>
      <Panel
        title="Chaîne de traitement"
        desc="Heartbeat des processus et état du flux"
      >
        <div className="pipeline-flow">
          {["producer", "consumer", "aggregation"].map((n, i) => (
            <React.Fragment key={n}>
              {i > 0 && <span className="connector">→</span>}
              <div>
                <strong>
                  {
                    [
                      "Simulateur Python",
                      "Consumer Kafka",
                      "Agrégateur MongoDB",
                    ][i]
                  }
                </strong>
                <Badge state={p?.heartbeats?.[n] ? "up" : "down"} />
                <small>{time(p?.heartbeats?.[n])}</small>
              </div>
            </React.Fragment>
          ))}
        </div>
      </Panel>
      <div className="metrics secondary">
        <Metric
          label="Événements Redis retenus"
          value={fmt(p?.stream_length)}
          icon={Database}
        />
        <Metric
          label="En attente d'agrégation"
          value={fmt(p?.pending)}
          icon={Clock}
          tone="orange"
        />
        <Metric label="Retard du groupe" value={fmt(p?.lag)} icon={Activity} />
        <Metric
          label="Messages invalides retenus"
          value={fmt(p?.dead_letter)}
          icon={AlertTriangle}
          tone="red"
        />
      </div>
      {p?.ml_evaluation && (
        <Panel
          title="Évaluation Isolation Forest"
          desc="Jeu de test simulé distinct de l’entraînement"
        >
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Méthode</th>
                  <th>Vrais positifs</th>
                  <th>Faux positifs</th>
                  <th>Faux négatifs</th>
                  <th>Précision</th>
                  <th>Rappel</th>
                  <th>F1</th>
                </tr>
              </thead>
              <tbody>
                {[
                  ["Isolation Forest", p.ml_evaluation.model],
                  ["Seuils", p.ml_evaluation.thresholds],
                ].map(([label, m]) => (
                  <tr key={label}>
                    <td>
                      <strong>{label}</strong>
                    </td>
                    <td>{m.tp}</td>
                    <td>{m.fp}</td>
                    <td>{m.fn}</td>
                    <td>{fmt(m.precision * 100, 1)} %</td>
                    <td>{fmt(m.recall * 100, 1)} %</td>
                    <td>{fmt(m.f1, 3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="metric-detail">
            {fmt(p.ml_evaluation.training_samples)} mesures normales
            d’entraînement · {fmt(p.ml_evaluation.test_samples)} mesures de test
          </p>
          <p className="metric-detail">
            Les scénarios anormaux du simulateur sont construits pour franchir
            les seuils configurés. Isolation Forest apprend la normalité sans
            étiquette et peut manquer des surchauffes ou des vibrations. Les
            deux méthodes sont évaluées sur les mêmes 600 mesures simulées, avec
            des résultats conservés tels que mesurés.
          </p>
        </Panel>
      )}
    </>
  );
}
const descriptions: Record<Page, string> = {
  dashboard:
    "Vue d’ensemble des performances et de la santé de votre usine virtuelle.",
  live: "Suivez les mesures des capteurs industriels en temps réel.",
  machines:
    "Configurez le parc, les affectations et les seuils de surveillance.",
  workers: "Gérez les opérateurs et leurs équipes de production.",
  parts: "Consultez les références et les quantités de démonstration.",
  history: "Analysez les fenêtres temporelles et comparez les performances.",
  alerts: "Surveillez les incidents détectés et suivez leur résolution.",
  pipeline:
    "Contrôlez la circulation des événements entre les bases de données.",
};
function App() {
  const readPage = () => {
    const p = location.hash.slice(1).split("?")[0] as Page;
    return nav.some((n) => n.id === p) ? p : "dashboard";
  };
  const [page, setPage] = useState<Page>(readPage),
    [mobile, setMobile] = useState(false);
  const health = useData<any>("/health", null, 10000);
  useEffect(() => {
    const change = () => {
      setPage(readPage());
      setMobile(false);
    };
    window.addEventListener("hashchange", change);
    return () => window.removeEventListener("hashchange", change);
  }, []);
  return (
    <div className="app">
      <aside className={"sidebar " + (mobile ? "open" : "")}>
        <a href="#dashboard" className="brand">
          <div className="brand-icon">
            <CircuitBoard size={27} />
          </div>
          <div>
            <strong>
              SmartFactory<span> IoT</span>
            </strong>
            <small>SUPERVISION INDUSTRIELLE</small>
          </div>
        </a>
        <div className="site">
          <Factory size={18} />
          <div>
            <strong>Usine virtuelle</strong>
            <small>EST Fkih Ben Salah</small>
          </div>
        </div>
        <div className="nav-label">SURVEILLANCE</div>
        <nav>
          {nav.map((n, i) => (
            <React.Fragment key={n.id}>
              {i === 2 && <div className="nav-label">GESTION DU PARC</div>}
              {i === 5 && <div className="nav-label">ANALYSE & SYSTÈME</div>}
              <a href={"#" + n.id} className={page === n.id ? "active" : ""}>
                <n.icon size={19} />
                {n.label}
              </a>
            </React.Fragment>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="simulation">
            <span className="pulse" />
            <div>
              <strong>Mode simulation</strong>
              <small>Données pédagogiques</small>
            </div>
          </div>
          <small>Bachelor Big Data · 2026–2027</small>
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div>
            <button
              className="icon-button menu"
              onClick={() => setMobile(!mobile)}
            >
              <Menu />
            </button>
            <span>Usine connectée</span>
            <span className="divider">/</span>
            <strong>{nav.find((n) => n.id === page)?.label}</strong>
          </div>
          <div>
            <span className="system-status">
              <i className={health.data?.status === "up" ? "good" : "bad"} />
              {health.data?.status === "up"
                ? "Services opérationnels"
                : health.data?.status === "degraded"
                  ? "Services dégradés"
                  : "État en vérification"}
            </span>
            <a href="#alerts" className="icon-button" title="Alertes">
              <Bell size={20} />
            </a>
            <div className="avatar">SF</div>
          </div>
        </header>
        <div className="content">
          <div className="page-title">
            <div>
              <div className="eyebrow">
                <span /> SMARTFACTORY /{" "}
                {page === "dashboard"
                  ? "SYNTHÈSE"
                  : nav.find((n) => n.id === page)?.label.toUpperCase()}
              </div>
              <h1>
                {page === "dashboard"
                  ? "Tableau de bord"
                  : nav.find((n) => n.id === page)?.label}
              </h1>
              <p>{descriptions[page]}</p>
            </div>
            <div className="live-tag">
              <span className="pulse" />
              Simulation active
            </div>
          </div>
          {page === "dashboard" ? (
            <Dashboard />
          ) : page === "live" ? (
            <LivePage />
          ) : page === "machines" || page === "workers" || page === "parts" ? (
            <Catalog key={page} kind={page} />
          ) : page === "history" ? (
            <HistoryPage />
          ) : page === "alerts" ? (
            <AlertsPage />
          ) : (
            <Pipeline />
          )}
          <footer>
            <span>SmartFactory-IoT · Prototype académique</span>
            <a href="/docs" target="_blank" rel="noreferrer">
              Documentation API <ArrowUpRight size={14} />
            </a>
          </footer>
        </div>
      </main>
    </div>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
