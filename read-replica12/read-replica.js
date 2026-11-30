// P12 · A second database, and the guest who cannot find her booking
// Ishga tushirish:  node read-replica.js
// Hech narsa o'rnatish shart emas. Primary va replica xotirada, vaqt esa "soxta soat"
// (shuning uchun hammasi bir zumda va har safar bir xil natija bilan ishlaydi).

// ============================================================================
// 0. Soxta soat
// ============================================================================
const clock = {
  t: 0,
  listeners: [],
  now() { return this.t; },
  advance(ms) { this.t += ms; this.listeners.forEach((f) => f()); },
};

// ============================================================================
// 1-qadam: PRIMARY va REPLICA
// ============================================================================
// Primary: hamma YOZISH shu yerga. Har bir o'zgarish jurnalga (WAL) yoziladi.
class Primary {
  constructor() { this.rows = new Map(); this.wal = []; this.lsn = 0; }
  write(id, row) {
    this.rows.set(id, row);
    this.wal.push({ lsn: ++this.lsn, committedAt: clock.now(), id, row });
    return this.lsn;
  }
  read(id) { return this.rows.get(id) ?? null; }
}

// Replica: primary jurnalini o'qib, o'zgarishlarni KECHIKIB qo'llaydi. Faqat o'qish.
//   networkMs - o'zgarish replica'ga yetib borish vaqti
//   applyMs   - bitta o'zgarishni qo'llash vaqti (ko'p yozish bo'lsa navbat yig'iladi)
class Replica {
  constructor(primary, { networkMs = 30, applyMs = 5 } = {}) {
    Object.assign(this, { primary, networkMs, applyMs });
    this.rows = new Map();
    this.appliedLsn = 0;
    this.lastReplayCommittedAt = 0;   // oxirgi qo'llangan o'zgarish primary'da qachon commit bo'lgan
    this.busyUntil = 0;
    this.paused = false;              // pg_wal_replay_pause() kabi
    this.stopped = false;             // docker stop replica kabi
    clock.listeners.push(() => this.catchUp());
  }
  catchUp() {
    if (this.paused || this.stopped) return;
    for (const e of this.primary.wal.slice(this.appliedLsn)) {
      const doneAt = Math.max(e.committedAt + this.networkMs, this.busyUntil) + this.applyMs;
      if (doneAt > clock.now()) break;
      this.rows.set(e.id, e.row);
      this.appliedLsn = e.lsn;
      this.lastReplayCommittedAt = e.committedAt;
      this.busyUntil = doneAt;
    }
  }
  read(id) {
    if (this.stopped) throw new Error("replica is down");
    return this.rows.get(id) ?? null;
  }

  // ---- 2-qadam: lag'ni o'lchashning ikki usuli ----------------------------
  // A) Postgres'dagi: now() - pg_last_xact_replay_timestamp()
  //    "Oxirgi qo'llangan o'zgarish qancha oldin commit bo'lgan"
  lagByReplayTimestamp() { return clock.now() - this.lastReplayCommittedAt; }
  // B) Haqiqiy lag: replica hali qo'llamagan eng eski o'zgarish qancha kutyapti
  realLag() {
    const pending = this.primary.wal.slice(this.appliedLsn);
    return pending.length ? clock.now() - pending[0].committedAt : 0;
  }
  pendingChanges() { return this.primary.lsn - this.appliedLsn; }
}

// ============================================================================
// Ilova (App): POST /reservations va GET /reservations/{id}
// ============================================================================
const RYW_WINDOW_MS = 5000;   // 4-qadam: 5 soniya

class App {
  constructor(primary, replica, { readYourWrites = false, synchronous = false, syncTimeoutMs = 2000 } = {}) {
    Object.assign(this, { primary, replica, readYourWrites, synchronous, syncTimeoutMs });
    this.nextId = 100;
    this.log = [];
  }

  // POST /reservations  -> har doim PRIMARY
  book(req) {
    const id = `R${++this.nextId}`;
    const lsn = this.primary.write(id, { id, ...req, status: "Confirmed" });

    // 5-qadam (2-qism): sinxron replikatsiya - bron replica ham olguncha kutadi
    if (this.synchronous) {
      const deadline = clock.now() + this.syncTimeoutMs;
      while (this.replica.appliedLsn < lsn) {
        if (clock.now() >= deadline) {
          return { status: 503, body: { error: "Waiting for replica timed out" } };
        }
        clock.advance(10);
      }
    }

    const res = { status: 201, body: { id } };
    // 4-qadam: yozishdan keyin cookie - "5 soniya primary'dan o'qi"
    if (this.readYourWrites) {
      res.setCookie = `ryw=${clock.now() + RYW_WINDOW_MS}; Max-Age=5; HttpOnly`;
    }
    return res;
  }

  // GET /reservations/{id}  -> router qaysi bazadan o'qishni hal qiladi
  getReservation(id, cookie = "") {
    const target = this.route(cookie);
    let row;
    try {
      row = (target === "primary" ? this.primary : this.replica).read(id);
    } catch {
      // Replica o'chgan bo'lsa, o'qishni primary'ga o'tkazamiz
      this.log.push("replica down -> primary'dan o'qildi");
      row = this.primary.read(id);
      return row ? { status: 200, body: row, from: "primary (fallback)" }
                 : { status: 404, body: { error: "Not found" }, from: "primary (fallback)" };
    }
    return row ? { status: 200, body: row, from: target }
               : { status: 404, body: { error: "Not found" }, from: target };
  }

  // ReadYourWrites router
  route(cookie) {
    if (!this.readYourWrites) return "replica";
    const m = /ryw=(\d+)/.exec(cookie);
    return m && Number(m[1]) > clock.now() ? "primary" : "replica";
  }
}

// Brauzer kabi: Set-Cookie dan cookie qiymatini olish
const cookieFrom = (res) => (res.setCookie ?? "").split(";")[0];

// ============================================================================
// DEMO + TESTLAR
// ============================================================================
const MAYA = { guestName: "Maya", guestEmail: "maya@example.com",
               room: "R7", checkIn: "2026-11-12", checkOut: "2026-11-14" };
const title = (t) => console.log(`\n${"=".repeat(64)}\n${t}\n${"=".repeat(64)}`);
let passed = 0, failed = 0;
const check = (name, ok) => { ok ? passed++ : failed++; console.log(`${ok ? "  ✅" : "  ❌"} ${name}`); };
const fresh = (opts) => {
  clock.t = 0; clock.listeners = [];
  const primary = new Primary();
  const replica = new Replica(primary);
  return { primary, replica, app: new App(primary, replica, opts) };
};

// ---------------------------------------------------------------------------
title("1. REPLICA qo'shildi: primary'ga yozilgan narsa replica'ga keladi");
{
  const { primary, replica } = fresh();
  primary.write("R1", { id: "R1", guestName: "Ali" });
  console.log("Yozildi. Darhol replica'da bormi?", replica.read("R1") ? "ha" : "YO'Q");
  clock.advance(100);
  console.log("100ms dan keyin replica'da bormi?", replica.read("R1") ? "ha" : "yo'q");
  check("Replica o'zgarishni bir lahzadan keyin oldi", replica.read("R1") !== null);
}

// ---------------------------------------------------------------------------
title("2. LAG'ni o'lchash: qaysi raqam yolg'on gapiradi?");
{
  const { primary, replica } = fresh();
  primary.write("R1", { id: "R1" });
  clock.advance(100);
  clock.advance(10000);   // 10 soniya hech kim bron qilmadi (tinch payt)
  console.log("TINCH payt (10 soniya yozish yo'q):");
  console.log(`  now() - pg_last_xact_replay_timestamp() = ${replica.lagByReplayTimestamp()}ms   <- YOLG'ON`);
  console.log(`  haqiqiy lag                              = ${replica.realLag()}ms`);
  console.log(`  qo'llanmagan o'zgarishlar               = ${replica.pendingChanges()}`);
  check("Tinch paytda timestamp usuli lag'ni katta ko'rsatadi, aslida replica to'liq yangi",
        replica.lagByReplayTimestamp() > 5000 && replica.realLag() === 0);

  for (let i = 0; i < 1500; i++) { primary.write(`B${i}`, { id: `B${i}` }); clock.advance(1); }
  console.log("\nYOZISH KO'P (1500 ta bron, har 1ms da bittadan):");
  console.log(`  haqiqiy lag                 = ${replica.realLag()}ms`);
  console.log(`  qo'llanmagan o'zgarishlar  = ${replica.pendingChanges()}`);
  check("Yozish ko'p bo'lganda lag soniyalarga yetadi", replica.realLag() > 1000);
}

// ---------------------------------------------------------------------------
title("3. BUG: Maya bron qildi, sahifani yangiladi -> 'topilmadi'");
{
  const { app, replica } = fresh();
  replica.paused = true;        // lag'ni aniq ko'rsatish uchun replica'ni pauza qilamiz
  const booked = app.book(MAYA);
  console.log("POST /reservations ->", booked.status, booked.body);
  clock.advance(200);
  const page = app.getReservation(booked.body.id);
  console.log(`GET /reservations/${booked.body.id} ->`, page.status, page.body, `(${page.from}dan)`);
  check("Bug tasdiqlandi: Maya o'zining yangi bronini ko'ra olmadi (404)", page.status === 404);
}

// ---------------------------------------------------------------------------
title("4. YECHIM: Read-Your-Writes cookie (5 soniya primary'dan o'qish)");
{
  const { app, replica } = fresh({ readYourWrites: true });
  replica.paused = true;
  const booked = app.book(MAYA);
  const cookie = cookieFrom(booked);
  console.log("POST /reservations ->", booked.status, "Set-Cookie:", booked.setCookie);

  clock.advance(200);
  const mine = app.getReservation(booked.body.id, cookie);
  console.log(`Maya (cookie bilan)    -> ${mine.status} (${mine.from}dan)`);
  check("Maya o'z bronini darhol ko'rdi", mine.status === 200 && mine.from === "primary");

  const other = app.getReservation(booked.body.id, "");
  console.log(`Boshqa mehmon (cookie yo'q) -> ${other.status} (${other.from}dan)`);
  check("Boshqa o'qishlar replica'ga ketyapti (primary yuklanmaydi)", other.from === "replica");

  replica.paused = false;
  clock.advance(5000);
  const later = app.getReservation(booked.body.id, cookie);
  console.log(`5 soniyadan keyin Maya -> ${later.status} (${later.from}dan)`);
  check("5 soniyadan keyin Maya ham replica'dan o'qiydi va bronni ko'radi",
        later.status === 200 && later.from === "replica");
}

// ---------------------------------------------------------------------------
title("5a. Replica TO'XTADI (asinxron replikatsiya)");
{
  const { app, replica } = fresh({ readYourWrites: true });
  replica.stopped = true;
  const booked = app.book(MAYA);
  console.log("POST /reservations ->", booked.status);
  const page = app.getReservation(booked.body.id, "");
  console.log(`GET (cookie yo'q) -> ${page.status} (${page.from})`);
  check("Replica o'chsa ham bron qilish ishlaydi", booked.status === 201);
  check("O'qishlar primary'ga o'tdi (fallback)", page.status === 200);
}

title("5b. Har bir bron replica'ni KUTADI (sinxron), keyin replica to'xtadi");
{
  const { app, replica } = fresh({ synchronous: true });
  const ok = app.book(MAYA);
  console.log(`Replica ishlayapti  -> POST ${ok.status} (bron ${clock.now()}ms davom etdi)`);
  replica.stopped = true;
  const start = clock.now();
  const stuck = app.book({ ...MAYA, room: "R8" });
  console.log(`Replica to'xtadi    -> POST ${stuck.status} ${JSON.stringify(stuck.body)} (${clock.now() - start}ms kutdi)`);
  check("Sinxron rejimda replica o'chsa, BRON QILISH ham to'xtaydi", stuck.status === 503);
}

console.log(`\nNatija: ${passed} ta o'tdi, ${failed} ta yiqildi`);
process.exitCode = failed ? 1 : 0;
