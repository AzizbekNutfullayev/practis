// P11 · Idempotent booking — hammasi bitta faylda (JavaScript)
// Ishga tushirish:  node idempotent-booking.js
// Hech narsa o'rnatish shart emas. "Baza" xotirada (Map), lekin Postgres kabi ishlaydi:
//   - PRIMARY KEY takrorlansa -> "duplicate key" xatosi (Postgres kodi 23505)
//   - tranzaksiya: hammasi birga saqlanadi yoki birga bekor bo'ladi

const crypto = require("crypto");

// ============================================================================
// 0. Kichik "baza"
// ============================================================================
class FakeDb {
  constructor() {
    this.reservations = new Map();     // id  -> bron
    this.idempotencyKeys = new Map();  // key -> { requestHash, reservationId }  (2-qadam)
  }

  // BEGIN ... COMMIT / ROLLBACK
  transaction(work) {
    const snapshot = {
      reservations: new Map(this.reservations),
      keys: new Map([...this.idempotencyKeys].map(([k, v]) => [k, { ...v }])),
    };
    try {
      return work(this);               // COMMIT
    } catch (err) {
      this.reservations = snapshot.reservations;   // ROLLBACK
      this.idempotencyKeys = snapshot.keys;
      throw err;
    }
  }

  // INSERT INTO idempotency_keys ... (key PRIMARY KEY)
  insertKey(key, requestHash) {
    if (this.idempotencyKeys.has(key)) {
      const err = new Error(`duplicate key value violates unique constraint "${key}"`);
      err.code = "23505";
      throw err;
    }
    this.idempotencyKeys.set(key, { requestHash, reservationId: null });
  }
}

// ============================================================================
// Yordamchi funksiyalar
// ============================================================================
let counter = 100;
const newId = () => `R${++counter}`;

const requestHash = (r) =>
  crypto.createHash("md5")
    .update([r.guestName, r.guestEmail, r.room, r.checkIn, r.checkOut].join("|"))
    .digest("hex");

const roomIsFree = (db, r) =>
  ![...db.reservations.values()].some(
    (x) => x.room === r.room && x.status === "Confirmed" &&
           x.checkIn < r.checkOut && x.checkOut > r.checkIn
  );

class Unavailable extends Error {}

// ============================================================================
// ESKI kod (P10): har bir POST yangi so'rov
// ============================================================================
function bookOld(db, req) {
  try {
    return db.transaction(() => {
      if (!roomIsFree(db, req)) throw new Unavailable();
      const booking = { id: newId(), ...req, status: "Confirmed" };
      db.reservations.set(booking.id, booking);
      return { status: 201, body: booking };
    });
  } catch (e) {
    if (e instanceof Unavailable) return { status: 409, body: { error: "Unavailable" } };
    throw e;
  }
}

// ============================================================================
// YANGI kod (P11): Idempotency-Key bilan   (3, 4, 5-qadamlar)
// ============================================================================
function book(db, req, idempotencyKey) {
  const hash = requestHash(req);
  try {
    // 3-qadam: kalit va bron BITTA tranzaksiyada
    return db.transaction(() => {
      db.insertKey(idempotencyKey, hash);                // 1. kalitni egallash
      if (!roomIsFree(db, req)) throw new Unavailable(); // 2. bron (P10 qoidasi)
      const booking = { id: newId(), ...req, status: "Confirmed" };
      db.reservations.set(booking.id, booking);
      db.idempotencyKeys.get(idempotencyKey).reservationId = booking.id; // 3. javobni eslab qolish
      return { status: 201, body: booking };
    });
  } catch (e) {
    if (e instanceof Unavailable) return { status: 409, body: { error: "Unavailable" } };

    // 4-qadam: "duplicate key" = bu RETRY. Bron qilmaymiz, birinchi javobni qaytaramiz.
    if (e.code === "23505") {
      const stored = db.idempotencyKeys.get(idempotencyKey);
      // 5-qadam: kalit o'sha, so'rov boshqa -> 422
      if (stored.requestHash !== hash) {
        return { status: 422, body: { error: "Idempotency-Key was reused for a different request" } };
      }
      return { status: 201, body: db.reservations.get(stored.reservationId) };
    }
    throw e;
  }
}

// ============================================================================
// 6-qadam: retry helper (exponential backoff + full jitter + deadline)
// ============================================================================
class LostReply extends Error {}

async function retry(call, {
  base = 100, cap = 2000, deadline = 5000,      // millisekund
  sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  now = () => Date.now(),
  random = Math.random,
  onWait = () => {},
} = {}) {
  const start = now();
  for (let attempt = 1; ; attempt++) {
    try {
      return await call();
    } catch (e) {
      if (!(e instanceof LostReply)) throw e;
      const ceiling = Math.min(cap, base * 2 ** attempt); // backoff
      const delay = random() * ceiling;                    // full jitter
      if (now() - start + delay > deadline) throw e;       // deadline
      onWait(attempt, delay);
      await sleep(delay);
    }
  }
}

// Server ishni bajaradi, lekin birinchi javob yo'lda yo'qoladi
function flakyNetwork(serverCall, loseFirst = 1) {
  let n = 0;
  return async () => {
    const res = serverCall();            // server bazaga YOZDI
    if (++n <= loseFirst) throw new LostReply();  // ...javob yetib bormadi
    return res;
  };
}

// ============================================================================
// DEMO + TESTLAR
// ============================================================================
const MAYA = { guestName: "Maya", guestEmail: "maya@example.com",
               room: "R7", checkIn: "2026-11-12", checkOut: "2026-11-14" };

const title = (t) => console.log(`\n${"=".repeat(60)}\n${t}\n${"=".repeat(60)}`);
let passed = 0, failed = 0;
const check = (name, ok) => {
  ok ? passed++ : failed++;
  console.log(`${ok ? "  ✅" : "  ❌"} ${name}`);
};

(async () => {
  // --- 1-qadam: bugni ko'rish -----------------------------------------------
  title("1. MUAMMO (eski P10): javob yo'qoldi, retry -> 409");
  {
    const db = new FakeDb();
    const call = flakyNetwork(() => bookOld(db, MAYA));
    try { await call(); } catch { console.log("1-urinish: javob yo'qoldi (server bronni SAQLADI)"); }
    const res = await call();
    console.log("2-urinish (retry):", res.status, res.body);
    console.log("Bazadagi bronlar:", db.reservations.size);
    check("Bug tasdiqlandi: Maya o'z xonasi uchun 409 oldi", res.status === 409);
  }

  // --- 4-qadam: yechim ------------------------------------------------------
  title("2. YECHIM: Idempotency-Key bilan retry -> o'sha bron qaytadi");
  const db = new FakeDb();
  const key = "k-" + crypto.randomBytes(2).toString("hex");
  console.log("Mijoz kalit yaratdi:", key);
  const res = await retry(flakyNetwork(() => book(db, MAYA, key)), {
    onWait: (a, d) => console.log(`  javob yo'q, ${a}-retrydan oldin ${Math.round(d)}ms kutamiz`),
  });
  console.log("Natija:", res.status, res.body);
  check("Retry 201 oldi", res.status === 201);
  check("Bazada faqat 1 ta bron (ikki marta emas)", db.reservations.size === 1);

  // --- 5-qadam: 422 ----------------------------------------------------------
  title("3. Bir xil kalit, BOSHQA so'rov -> 422");
  const r422 = book(db, { ...MAYA, room: "R9" }, key);
  console.log(r422.status, r422.body);
  check("422 qaytdi", r422.status === 422);
  check("Kalit yangi bron yaratmadi", db.reservations.size === 1);

  // --- Haqiqiy band xona hali ham 409 -----------------------------------------
  title("4. Boshqa mehmon, yangi kalit, o'sha xona -> 409 (to'g'ri)");
  const tom = { ...MAYA, guestName: "Tom", guestEmail: "tom@example.com" };
  const r409 = book(db, tom, "k-tom1");
  console.log(r409.status, r409.body);
  check("Tom 409 oldi", r409.status === 409);
  check("409 bo'lganda Tomning kaliti ham bekor bo'ldi (rollback)", !db.idempotencyKeys.has("k-tom1"));

  // --- 6-qadam: deadline (soxta soat bilan, bir zumda) -------------------------
  title("5. Server umuman javob bermasa: retry deadline'da TO'XTAYDI");
  let fakeTime = 0, calls = 0;
  try {
    await retry(async () => { calls++; throw new LostReply(); }, {
      base: 100, cap: 1000, deadline: 3000,
      sleep: async (ms) => { fakeTime += ms; },
      now: () => fakeTime,
      random: () => 1,  // eng uzun kutish
      onWait: (a, d) => console.log(`  ${a}-retry, kutish ${Math.round(d)}ms`),
    });
    check("Retry to'xtashi kerak edi", false);
  } catch (e) {
    console.log(`Deadline tugadi -> ${calls} urinishdan keyin to'xtadik`);
    check("Deadline'dan oshmadi", e instanceof LostReply && fakeTime <= 3000);
  }

  console.log(`\nNatija: ${passed} ta o'tdi, ${failed} ta yiqildi`);
  process.exitCode = failed ? 1 : 0;
})();
