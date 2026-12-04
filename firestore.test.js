const {
  initializeTestEnvironment,
  assertFails,
  assertSucceeds,
} = require("@firebase/rules-unit-testing");
const { test, before, after, beforeEach } = require("node:test");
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
