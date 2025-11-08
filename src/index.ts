import {onCall, HttpsError} from "firebase-functions/v2/https";
import {onSchedule} from "firebase-functions/v2/scheduler";
import * as adminApp from "firebase-admin/app";
import * as fa from "firebase-admin/firestore";

adminApp.initializeApp();
const db=fa.getFirestore();

/**
 * Convert Firestore Timestamp|Date|number|string to Date.
 * @param {unknown} v Timestamp-like value.
 * @return {Date|null} Normalized Date or null.
 */
function toDate(v: unknown): Date|null {
  if (!v) return null;
  const maybeTs=v as {toDate?:()=>Date};
  if (typeof maybeTs.toDate==="function") return maybeTs.toDate();
  if (v instanceof Date) return v;
  if (typeof v==="string"||typeof v==="number") return new Date(v);
  return null;
}

/**
 * Compute the minimum next bid from start price and highest bid.
 * @param {number} startPrice Auction starting price.
 * @param {number} [highest] Current highest bid.
 * @return {number} The minimum allowed next bid.
 */
function minNextBid(startPrice: number, highest?: number): number {
  const base=Math.max(startPrice||0, highest||0);
  const inc=base<1000?10:base<5000?50:100;
  return base+inc;
}

/**
 * Now in milliseconds.
 * @return {number} Current epoch ms.
 */
function nowTs(): number {
  return Date.now();
}

/**
 * Batch size for scheduled jobs.
 * @param {number} [n] Desired size (default 50).
 * @return {number} The batch size to use.
 */
function batchSize(n=50): number {
  return n;
}

type AuctionDoc={
  startAt?: unknown;
  endAt?: unknown;
  status?: unknown;
  startPrice?: unknown;
  reservePrice?: unknown;
  highestBid?: unknown;
};

type BidDoc={
  auctionId: string;
  userUid: string;
  amount: number;
  placedAt: FirebaseFirestore.FieldValue;
};

type PlaceBidBody={auctionId?: string;amount?: number};

/**
 * Callable: placeBid
 * - Verifies auth.
 * - Ensures auction is live by time or status.
 * - Enforces minimum next bid.
 * - Writes bid in a txn and caches highestBid.
 */
export const placeBid=onCall(async (request)=>{
  const authUid=request.auth?.uid;
  if (!authUid) {
    throw new HttpsError("unauthenticated", "Login required.");
  }

  const data=request.data as PlaceBidBody;
  const auctionId=String(data.auctionId||"");
  const amount=Number(data.amount||0);

  if (!auctionId||!(amount>0)) {
    throw new HttpsError(
      "invalid-argument",
      "auctionId and positive amount are required."
    );
  }

  const auctionRef=db.collection("auctions").doc(auctionId);
  const bidsCol=db.collection("bids");

  const result=await db.runTransaction(async (tx)=>{
    const aSnap=await tx.get(auctionRef);
    if (!aSnap.exists) {
      throw new HttpsError("not-found", "Auction not found.");
    }

    const auction=aSnap.data() as AuctionDoc;

    const now=nowTs();
    const s=toDate(auction.startAt)?.getTime()??0;
    const e=toDate(auction.endAt)?.getTime()??0;
    const liveByTime=now>=s&&now<=e;
    const isLive=auction.status==="live"||liveByTime;

    if (!isLive) {
      throw new HttpsError("failed-precondition", "Auction is not live.");
    }

    let highest=Number(auction.highestBid||0);
    if (!highest||highest<0) {
      const top=await tx.get(
        bidsCol
          .where("auctionId", "==", auctionId)
          .orderBy("amount", "desc")
          .limit(1)
      );
      highest=top.empty?0:Number(top.docs[0].get("amount")||0);
    }

    const startPrice=Number(auction.startPrice||0);
    const nextMin=minNextBid(startPrice, highest);

    if (amount<nextMin) {
      throw new HttpsError(
        "failed-precondition",
        "Bid must be at least "+String(nextMin)+"."
      );
    }

    const bidDocRef=bidsCol.doc();
    const bidDoc: BidDoc={
      auctionId,
      userUid: authUid,
      amount,
      placedAt: fa.FieldValue.serverTimestamp(),
    };
    tx.set(bidDocRef, bidDoc);

    tx.update(auctionRef, {
      highestBid: amount,
      updatedAt: fa.FieldValue.serverTimestamp(),
    });

    return {
      highest: amount,
      nextMin: minNextBid(startPrice, amount),
    };
  });

  return {ok: true, ...result};
});

/**
 * Scheduled: startAuctions
 * Flip scheduled → live when startAt has passed.
 * Runs every minute in Asia/Colombo.
 */
export const startAuctions=onSchedule(
  {schedule: "every 1 minutes", timeZone: "Asia/Colombo"},
  async ()=>{
    const now=nowTs();
    const qs=await db
      .collection("auctions")
      .where("status", "==", "scheduled")
      .where("startAt", "<=", new Date(now))
      .limit(batchSize())
      .get();

    if (qs.empty) return;

    const batch=db.batch();
    qs.docs.forEach((docSnap)=>{
      batch.update(docSnap.ref, {
        status: "live",
        updatedAt: fa.FieldValue.serverTimestamp(),
      });
    });
    await batch.commit();
  }
);

/**
 * Scheduled: endAuctions
 * Flip live → ended or settlement_pending after endAt.
 * If reserve met, record winner; else just end it.
 * Runs every minute in Asia/Colombo.
 */
export const endAuctions=onSchedule(
  {schedule: "every 1 minutes", timeZone: "Asia/Colombo"},
  async ()=>{
    const now=nowTs();

    const qe=await db
      .collection("auctions")
      .where("status", "==", "live")
      .where("endAt", "<=", new Date(now))
      .limit(batchSize())
      .get();

    for (const a of qe.docs) {
      await db.runTransaction(async (tx)=>{
        const ref=a.ref;
        const snap=await tx.get(ref);
        if (!snap.exists) return;

        const auction=snap.data() as AuctionDoc;
        const end=toDate(auction.endAt)?.getTime()??0;
        const shouldEnd=auction.status==="live"&&now>end;
        if (!shouldEnd) return;

        const bidsRef=db.collection("bids");
        const top=await tx.get(
          bidsRef
            .where("auctionId", "==", a.id)
            .orderBy("amount", "desc")
            .limit(1)
        );

        if (top.empty) {
          tx.update(ref, {
            status: "ended",
            winnerBidId: null,
            winnerUserUid: null,
            updatedAt: fa.FieldValue.serverTimestamp(),
          });
          return;
        }

        const topDoc=top.docs[0];
        const topAmount=Number(topDoc.get("amount")||0);
        const topUser=String(topDoc.get("userUid")||"");
        const reserve=Number(auction.reservePrice||0);

        if (reserve>0&&topAmount<reserve) {
          tx.update(ref, {
            status: "ended",
            winnerBidId: null,
            winnerUserUid: null,
            highestBid: topAmount,
            updatedAt: fa.FieldValue.serverTimestamp(),
          });
          return;
        }

        tx.update(ref, {
          status: "ended",
          winnerBidId: topDoc.id,
          winnerUserUid: topUser,
          highestBid: topAmount,
          updatedAt: fa.FieldValue.serverTimestamp(),
        });
      });
    }
  }
);
/**
 * Callable: settleAuction
 * Winner pays and closes the auction.
 * Verifies caller is winner and auction is settlement_pending.
 * Creates a payment document and marks auction settled.
 */
export const settleAuction=onCall(async (request)=>{
  const authUid=request.auth?.uid;
  if (!authUid) {
    throw new HttpsError("unauthenticated", "Login required.");
  }

  const data=request.data as {auctionId?:string;amount?:number;note?:string};
  const auctionId=String(data.auctionId||"");
  const amount=Number(data.amount||0);
  const note=(data.note&&String(data.note))||"winner payment";

  if (!auctionId||!(amount>0)) {
    throw new HttpsError(
      "invalid-argument",
      "auctionId and positive amount are required."
    );
  }

  const auctionRef=db.collection("auctions").doc(auctionId);
  const paymentsCol=db.collection("payments");

  const result=await db.runTransaction(async (tx)=>{
    const aSnap=await tx.get(auctionRef);
    if (!aSnap.exists) {
      throw new HttpsError("not-found", "Auction not found.");
    }
    const auction=aSnap.data() as {
      status?:unknown;winnerUserUid?:unknown;highestBid?:unknown;shopId?:unknown
    };

    if (auction.status!=="settlement_pending") {
      throw new HttpsError(
        "failed-precondition",
        "Auction is not awaiting settlement."
      );
    }
    if (auction.winnerUserUid!==authUid) {
      throw new HttpsError(
        "permission-denied",
        "Only the winner can settle this auction."
      );
    }
    const due=Number(auction.highestBid||0);
    if (amount<due) {
      throw new HttpsError(
        "failed-precondition",
        "Amount is less than winning bid."
      );
    }

    const payRef=paymentsCol.doc();
    tx.set(payRef, {
      type: "auction_winner",
      auctionId,
      userUid: authUid,
      shopId: auction.shopId||null,
      amount,
      note,
      createdAt: fa.FieldValue.serverTimestamp(),
    });

    tx.update(auctionRef, {
      status: "settled",
      settledAt: fa.FieldValue.serverTimestamp(),
      updatedAt: fa.FieldValue.serverTimestamp(),
    });

    return {ok: true};
  });

  return result;
});
