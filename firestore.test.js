const {
  initializeTestEnvironment,
  assertFails,
  assertSucceeds,
} = require("@firebase/rules-unit-testing");
const { test, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");

let testEnv;
const PROJECT_ID = process.env.GCP_PROJECT || "demo-no-project";
const ALICE_UID = "alice_uid_123";
const BOB_UID = "bob_uid_456";

const [emulatorHost, emulatorPortStr] = (process.env.FIRESTORE_EMULATOR_HOST || "127.0.0.1:8085").split(":");
const emulatorPort = parseInt(emulatorPortStr, 10);

before(async () => {
  const rules = fs.readFileSync("./firestore.rules", "utf8");
  testEnv = await initializeTestEnvironment({
    projectId: PROJECT_ID,
    firestore: {
      rules,
      host: emulatorHost,
      port: emulatorPort,
    },
  });
});

after(async () => {
  if (testEnv) {
    await testEnv.cleanup();
  }
});

beforeEach(async () => {
  if (testEnv) {
    await testEnv.clearFirestore();
  }
});

test("Unauthenticated users cannot read or write any QELION collections", async () => {
  const unauthDb = testEnv.unauthenticatedContext().firestore();
  const now = new Date(Date.now() - 1000);

  await assertFails(unauthDb.collection("users").doc(ALICE_UID).get());
  await assertFails(unauthDb.collection("users").doc(ALICE_UID).collection("conversations").get());
  await assertFails(
    unauthDb.collection("users").doc(ALICE_UID).set({
      userId: ALICE_UID,
      startupDestination: "NEW_CHAT",
      developerIntroShown: false,
      createdAt: now,
      updatedAt: now,
    })
  );
});

test("User profile enforces strict ownership, no list, and valid updates", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const created = new Date(Date.now() - 5000);

  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID).set({
      userId: ALICE_UID,
      displayName: "Alice",
      email: "alice@example.com",
      startupDestination: "NEW_CHAT",
      developerIntroShown: false,
      createdAt: created,
      updatedAt: created,
    })
  );

  // Partial preference sync update succeeds
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID).update({
      startupDestination: "LAST_CONVERSATION",
      developerIntroShown: true,
      updatedAt: new Date(Date.now() - 1000),
    })
  );

  // Listing /users is forbidden, Bob cannot read or write Alice's profile
  await assertFails(aliceDb.collection("users").get());
  await assertFails(bobDb.collection("users").doc(ALICE_UID).get());
  await assertFails(
    bobDb.collection("users").doc(ALICE_UID).update({
      startupDestination: "NEW_CHAT",
      updatedAt: new Date(Date.now() - 500),
    })
  );

  // Shadow field injection rejected
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID).update({
      isAdmin: true,
      updatedAt: new Date(Date.now() - 500),
    })
  );
});

test("Owner can create, list, rename, summarize, and delete conversations and messages", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const created = new Date(Date.now() - 10000);
  const convId = "conv-123";
  const msgId = "msg-1";

  // Empty subcollection list succeeds for owner
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID).collection("conversations").get()
  );

  // Creating message without existing parent conversation fails
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .collection("messages").doc(msgId)
      .set({
        userId: ALICE_UID,
        conversationId: convId,
        role: "USER",
        content: "Orphan",
        clientCreatedAt: 1000,
        failed: false,
        createdAt: created,
        updatedAt: created,
      })
  );

  // Create conversation (no @DocumentId `id` field)
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .set({
        userId: ALICE_UID,
        title: "Analiză proiect",
        clientCreatedAt: 1000,
        clientUpdatedAt: 1000,
        createdAt: created,
        updatedAt: created,
      })
  );

  // Rename & update summary succeed
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .update({
        title: "Analiză proiect QELION",
        clientUpdatedAt: 2000,
        updatedAt: new Date(Date.now() - 2000),
      })
  );

  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .update({
        summaryMemory: "Discuție despre arhitectură.",
        updatedAt: new Date(Date.now() - 1000),
      })
  );

  // Create message with optional document attachment
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .collection("messages").doc(msgId)
      .set({
        userId: ALICE_UID,
        conversationId: convId,
        role: "USER",
        content: "Rezumă documentul",
        attachmentName: "contract.pdf",
        attachmentFormat: "PDF",
        attachmentContent: "Text extras din PDF",
        clientCreatedAt: 1500,
        failed: false,
        createdAt: created,
        updatedAt: created,
      })
  );

  // Atomic batch write matching saveMessage(): create message + update conversation metadata
  const batch = aliceDb.batch();
  const batchMsgRef = aliceDb.collection("users").doc(ALICE_UID)
    .collection("conversations").doc(convId)
    .collection("messages").doc("msg-batch-2");
  const convRef = aliceDb.collection("users").doc(ALICE_UID)
    .collection("conversations").doc(convId);
  const batchTs = new Date(Date.now() - 500);
  batch.set(batchMsgRef, {
    userId: ALICE_UID,
    conversationId: convId,
    role: "ASSISTANT",
    content: "Rezumat generat.",
    clientCreatedAt: 2500,
    failed: false,
    createdAt: batchTs,
    updatedAt: batchTs,
  });
  batch.update(convRef, {
    clientUpdatedAt: 2500,
    updatedAt: batchTs,
  });
  await assertSucceeds(batch.commit());

  // Ordered queries matching Kotlin repository succeed
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations")
      .orderBy("clientUpdatedAt", "desc")
      .get()
  );
  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .collection("messages")
      .orderBy("clientCreatedAt", "asc")
      .get()
  );

  // Bob cannot read, list, or write Alice's conversations or messages
  await assertFails(bobDb.collection("users").doc(ALICE_UID).collection("conversations").get());
  await assertFails(
    bobDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .collection("messages").get()
  );
  await assertFails(
    bobDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .delete()
  );

  // Immutable timestamp & extra `id` field rejected
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc("conv-with-id")
      .set({
        id: "conv-with-id",
        userId: ALICE_UID,
        title: "Invalid",
        clientCreatedAt: 1000,
        clientUpdatedAt: 1000,
        createdAt: created,
        updatedAt: created,
      })
  );
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("conversations").doc(convId)
      .update({
        createdAt: new Date(Date.now() - 500),
        updatedAt: new Date(Date.now() - 500),
      })
  );
});

test("Owner can manage memoryFacts while cross-user and tampered writes fail", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const created = new Date(Date.now() - 4000);
  const factId = "fact-1";

  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("memoryFacts").doc(factId)
      .set({
        userId: ALICE_UID,
        factKey: "Stil",
        factValue: "Răspunde concis în română",
        clientUpdatedAt: 3000,
        createdAt: created,
        updatedAt: created,
      })
  );

  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("memoryFacts").doc(factId)
      .update({
        factKey: "Stil",
        factValue: "Exemple practice în Kotlin",
        clientUpdatedAt: 4000,
        updatedAt: new Date(Date.now() - 1000),
      })
  );

  await assertSucceeds(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("memoryFacts")
      .orderBy("clientUpdatedAt", "desc")
      .get()
  );

  // Future timestamp rejected
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID)
      .collection("memoryFacts").doc("fact-future")
      .set({
        userId: ALICE_UID,
        factKey: "Viitor",
        factValue: "Invalid",
        clientUpdatedAt: 5000,
        createdAt: new Date(Date.now() + 60000),
        updatedAt: new Date(Date.now() + 60000),
      })
  );

  // Cross-user access denied
  await assertFails(bobDb.collection("users").doc(ALICE_UID).collection("memoryFacts").get());
  await assertFails(bobDb.collection("users").doc(ALICE_UID).collection("memoryFacts").doc(factId).delete());
});

test("Immediate createConversation followed by saveMessage atomic batch and deterministic documentId ordering succeed", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const created = new Date(Date.now() - 2000);
  const convId = "conv-immediate-1";
  const convRef = aliceDb.collection("users").doc(ALICE_UID).collection("conversations").doc(convId);

  // Create conversation and immediately enqueue atomic saveMessage batch
  await assertSucceeds(
    convRef.set({
      userId: ALICE_UID,
      title: "Conversație imediată",
      clientCreatedAt: 5000,
      clientUpdatedAt: 5000,
      createdAt: created,
      updatedAt: created,
    })
  );

  // Two messages with identical clientCreatedAt to exercise secondary documentId() tie-breaker
  const batchB = aliceDb.batch();
  batchB.set(convRef.collection("messages").doc("msg-b"), {
    userId: ALICE_UID,
    conversationId: convId,
    role: "ASSISTANT",
    content: "Răspuns B",
    clientCreatedAt: 5000,
    failed: false,
    createdAt: created,
    updatedAt: created,
  });
  batchB.update(convRef, { clientUpdatedAt: 5000, updatedAt: created });
  await assertSucceeds(batchB.commit());

  const batchA = aliceDb.batch();
  batchA.set(convRef.collection("messages").doc("msg-a"), {
    userId: ALICE_UID,
    conversationId: convId,
    role: "USER",
    content: "Mesaj A",
    clientCreatedAt: 5000,
    failed: false,
    createdAt: created,
    updatedAt: created,
  });
  batchA.update(convRef, { clientUpdatedAt: 5000, updatedAt: created });
  await assertSucceeds(batchA.commit());

  const orderedSnap = await assertSucceeds(
    convRef
      .collection("messages")
      .orderBy("clientCreatedAt", "asc")
      .orderBy("__name__", "asc")
      .get()
  );
  const assert = require("node:assert/strict");
  assert.deepEqual(
    orderedSnap.docs.map((d) => d.id),
    ["msg-a", "msg-b"]
  );
});

test("Owner can delete messages, conversations, memoryFacts, and profile doc while unauthorized user is rejected", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const unauthDb = testEnv.unauthenticatedContext().firestore();
  const now = new Date(Date.now() - 2000);
  const userRef = aliceDb.collection("users").doc(ALICE_UID);
  const convRef = userRef.collection("conversations").doc("conv-del-1");
  const msg1Ref = convRef.collection("messages").doc("m-1");
  const msg2Ref = convRef.collection("messages").doc("m-2");
  const factRef = userRef.collection("memoryFacts").doc("f-1");

  await assertSucceeds(
    userRef.set({
      userId: ALICE_UID,
      startupDestination: "NEW_CHAT",
      developerIntroShown: true,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertSucceeds(
    convRef.set({
      userId: ALICE_UID,
      title: "De șters",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertSucceeds(
    msg1Ref.set({
      userId: ALICE_UID,
      conversationId: "conv-del-1",
      role: "USER",
      content: "Unu",
      clientCreatedAt: 100,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertSucceeds(
    msg2Ref.set({
      userId: ALICE_UID,
      conversationId: "conv-del-1",
      role: "ASSISTANT",
      content: "Doi",
      clientCreatedAt: 200,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertSucceeds(
    factRef.set({
      userId: ALICE_UID,
      factKey: "Cheie",
      factValue: "Valoare",
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Unauthorized deletes denied
  const bobUserRef = bobDb.collection("users").doc(ALICE_UID);
  await assertFails(bobUserRef.collection("conversations").doc("conv-del-1").collection("messages").doc("m-1").delete());
  await assertFails(bobUserRef.collection("conversations").doc("conv-del-1").delete());
  await assertFails(bobUserRef.collection("memoryFacts").doc("f-1").delete());
  await assertFails(bobUserRef.delete());
  await assertFails(unauthDb.collection("users").doc(ALICE_UID).delete());

  // Owner batch-deletes child messages first, then parent conversation, facts, and profile doc
  const msgBatch = aliceDb.batch();
  msgBatch.delete(msg1Ref);
  msgBatch.delete(msg2Ref);
  await assertSucceeds(msgBatch.commit());
  await assertSucceeds(convRef.delete());
  await assertSucceeds(factRef.delete());
  await assertSucceeds(userRef.delete());
});

test("Document size, enum, type, negative timestamp, parent-child ID, and userId spoofing restrictions are enforced", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const now = new Date(Date.now() - 2000);
  const convId = "conv-valid-1";
  const convRef = aliceDb.collection("users").doc(ALICE_UID).collection("conversations").doc(convId);

  // Empty & oversized conversation title rejected
  await assertFails(
    convRef.set({
      userId: ALICE_UID,
      title: "",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertFails(
    convRef.set({
      userId: ALICE_UID,
      title: "T".repeat(201),
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  // Negative clientCreatedAt rejected
  await assertFails(
    convRef.set({
      userId: ALICE_UID,
      title: "Valid",
      clientCreatedAt: -1,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  // Spoofed userId inside own namespace rejected
  await assertFails(
    convRef.set({
      userId: BOB_UID,
      title: "Spoof",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  // Cross-user create rejected even with matching path userId
  await assertFails(
    bobDb.collection("users").doc(ALICE_UID).collection("conversations").doc("conv-bob").set({
      userId: ALICE_UID,
      title: "Cross-user",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Create valid parent conversation
  await assertSucceeds(
    convRef.set({
      userId: ALICE_UID,
      title: "Valid",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Oversized summaryMemory rejected (> 20000 chars)
  await assertFails(
    convRef.update({
      summaryMemory: "S".repeat(20001),
      updatedAt: now,
    })
  );

  // Parent-child conversationId mismatch rejected
  await assertFails(
    convRef.collection("messages").doc("msg-mismatch").set({
      userId: ALICE_UID,
      conversationId: "other-conv-id",
      role: "USER",
      content: "Mismatch",
      clientCreatedAt: 100,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Invalid role enum rejected
  await assertFails(
    convRef.collection("messages").doc("msg-bad-role").set({
      userId: ALICE_UID,
      conversationId: convId,
      role: "SYSTEM",
      content: "Not allowed",
      clientCreatedAt: 100,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Invalid attachmentFormat rejected
  await assertFails(
    convRef.collection("messages").doc("msg-bad-format").set({
      userId: ALICE_UID,
      conversationId: convId,
      role: "USER",
      content: "File",
      attachmentName: "script.exe",
      attachmentFormat: "EXE",
      attachmentContent: "binary",
      clientCreatedAt: 100,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Oversized message content (> 250000 chars) rejected
  await assertFails(
    convRef.collection("messages").doc("msg-huge").set({
      userId: ALICE_UID,
      conversationId: convId,
      role: "ASSISTANT",
      content: "A".repeat(250001),
      clientCreatedAt: 100,
      failed: false,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Wrong field type (`failed` as string) rejected
  await assertFails(
    convRef.collection("messages").doc("msg-bad-type").set({
      userId: ALICE_UID,
      conversationId: convId,
      role: "USER",
      content: "Salut",
      clientCreatedAt: 100,
      failed: "false",
      createdAt: now,
      updatedAt: now,
    })
  );

  // Oversized memoryFact value (> 4000 chars) and empty key rejected
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID).collection("memoryFacts").doc("fact-huge").set({
      userId: ALICE_UID,
      factKey: "Cheie",
      factValue: "V".repeat(4001),
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID).collection("memoryFacts").doc("fact-empty-key").set({
      userId: ALICE_UID,
      factKey: "",
      factValue: "Valoare",
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );

  // Invalid document ID with forbidden chars rejected
  await assertFails(
    aliceDb.collection("users").doc(ALICE_UID).collection("conversations").doc("bad id with spaces!").set({
      userId: ALICE_UID,
      title: "Bad ID",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    })
  );
});

test("collectionGroup('messages') enforces owner-only list, supports orphan cleanup, and isolates users", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const bobDb = testEnv.authenticatedContext(BOB_UID).firestore();
  const unauthDb = testEnv.unauthenticatedContext().firestore();
  const now = new Date(Date.now() - 1000);

  // Seed active & orphan messages for Alice and Bob without tripping creation order.
  await testEnv.withSecurityRulesDisabled(async (context) => {
    const adminDb = context.firestore();
    const aliceActiveConv = adminDb.collection("users").doc(ALICE_UID).collection("conversations").doc("conv-active");
    await aliceActiveConv.set({
      userId: ALICE_UID,
      title: "Alice active",
      clientCreatedAt: 100,
      clientUpdatedAt: 100,
      createdAt: now,
      updatedAt: now,
    });
    await aliceActiveConv.collection("messages").doc("msg-shared-id").set({
      userId: ALICE_UID,
      conversationId: "conv-active",
      role: "USER",
      content: "Alice active msg",
      clientCreatedAt: 101,
      failed: false,
      createdAt: now,
      updatedAt: now,
    });
    // Orphan message for Alice (parent conversation document does NOT exist)
    await adminDb
      .collection("users")
      .doc(ALICE_UID)
      .collection("conversations")
      .doc("conv-deleted-parent")
      .collection("messages")
      .doc("msg-shared-id")
      .set({
        userId: ALICE_UID,
        conversationId: "conv-deleted-parent",
        role: "ASSISTANT",
        content: "Alice orphan msg",
        clientCreatedAt: 102,
        failed: false,
        createdAt: now,
        updatedAt: now,
      });

    // Orphan message for Bob (must never be visible or deletable by Alice)
    await adminDb
      .collection("users")
      .doc(BOB_UID)
      .collection("conversations")
      .doc("bob-deleted-parent")
      .collection("messages")
      .doc("bob-orphan-1")
      .set({
        userId: BOB_UID,
        conversationId: "bob-deleted-parent",
        role: "USER",
        content: "Bob private orphan",
        clientCreatedAt: 103,
        failed: false,
        createdAt: now,
        updatedAt: now,
      });
  });

  // Unauthenticated and unfiltered collectionGroup queries must fail.
  await assertFails(unauthDb.collectionGroup("messages").where("userId", "==", ALICE_UID).get());
  await assertFails(aliceDb.collectionGroup("messages").get());
  await assertFails(bobDb.collectionGroup("messages").where("userId", "==", ALICE_UID).get());

  // Owner-scoped query returns ONLY Alice's active + orphan messages (never Bob's).
  const aliceSnap = await assertSucceeds(
    aliceDb.collectionGroup("messages").where("userId", "==", ALICE_UID).get()
  );
  const alicePaths = aliceSnap.docs.map((d) => d.ref.path).sort();
  assert.deepEqual(alicePaths, [
    `users/${ALICE_UID}/conversations/conv-active/messages/msg-shared-id`,
    `users/${ALICE_UID}/conversations/conv-deleted-parent/messages/msg-shared-id`,
  ]);

  // Alice can delete her own orphan message even though parent conversation doc is absent.
  const aliceOrphanRef = aliceDb
    .collection("users")
    .doc(ALICE_UID)
    .collection("conversations")
    .doc("conv-deleted-parent")
    .collection("messages")
    .doc("msg-shared-id");
  await assertSucceeds(aliceOrphanRef.delete());

  // Alice cannot delete Bob's orphan message.
  const bobOrphanRef = aliceDb
    .collection("users")
    .doc(BOB_UID)
    .collection("conversations")
    .doc("bob-deleted-parent")
    .collection("messages")
    .doc("bob-orphan-1");
  await assertFails(bobOrphanRef.delete());

  // Bob's orphan message remains intact.
  const bobSnap = await assertSucceeds(
    bobDb.collectionGroup("messages").where("userId", "==", BOB_UID).get()
  );
  assert.equal(bobSnap.size, 1);
  assert.equal(bobSnap.docs[0].id, "bob-orphan-1");
});

test("Owner can commit a 100-operation migration message batch under MAX_BATCH_OPS rules", async () => {
  const aliceDb = testEnv.authenticatedContext(ALICE_UID).firestore();
  const now = new Date(Date.now() - 2000);
  const convId = "conv-batch-100";
  const convRef = aliceDb.collection("users").doc(ALICE_UID).collection("conversations").doc(convId);

  await assertSucceeds(
    convRef.set({
      userId: ALICE_UID,
      title: "Migrare lot 100",
      clientCreatedAt: 1000,
      clientUpdatedAt: 1000,
      createdAt: now,
      updatedAt: now,
    })
  );

  const batch = aliceDb.batch();
  for (let i = 0; i < 100; i++) {
    const msgRef = convRef.collection("messages").doc(`migrated-msg-${i}`);
    batch.set(msgRef, {
      userId: ALICE_UID,
      conversationId: convId,
      role: i % 2 === 0 ? "USER" : "ASSISTANT",
      content: `Mesaj migrat ${i}`,
      clientCreatedAt: 2000 + i,
      failed: false,
      createdAt: now,
      updatedAt: now,
    });
  }
  await assertSucceeds(batch.commit());

  const readBack = await assertSucceeds(convRef.collection("messages").get());
  assert.equal(readBack.size, 100);
});

