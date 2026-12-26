using NymBroker.Core.Endpoint;
using NymBroker.Core.Endpoint.Queue;
using NymBroker.PayloadProtectionSample;
using NymBroker.PayloadProtectionSample.Billing;
using NymBroker.PayloadProtectionSample.Messages;

// Payload protection (#135) on a SQLite queue shared by a shop (sender) and billing (receiver). Self-checking: exits 0
// when every expectation holds, 1 otherwise.
//
//   dotnet run --project samples/NymBroker.PayloadProtectionSample
//
// The queue is filled first, then billing starts:
//  1. The shop sends a payment encrypted with key "2026-10". The row in the table holds ciphertext, while the id,
//     type and timestamps stay readable.
//  2. Key rotation: the shop now encrypts with "2026-11". Billing has both keys, so it reads both payments.
//  3. A legacy sender without protection posts plaintext. Billing requires protection on its queue, so the message is
//     dead-lettered as PayloadNotProtected.
//  4. A sender with a key billing doesn't have: dead-lettered as PayloadUnprotectFailed.
//  5. Someone with database access edits an encrypted payload: AES-GCM detects it, also PayloadUnprotectFailed.
// Dead-lettered protected messages stay encrypted in the table.

const string Card = "4111 1111 1111 1111";

using var table = new PaymentsTable();
var keys = new KeyStore();
var shop = new Shop(table);
var checks = new Checklist();

// --- The shop posts while billing is down ---

Console.WriteLine("The shop posts to the Payments queue");
await shop.PostAsync(new PaymentRequested("ORD-001", Card, 120m), keys.Protector(KeyStore.October));
await shop.PostAsync(new PaymentRequested("ORD-002", Card, 80m), keys.Protector(KeyStore.November));   // after rotation
await shop.PostUnprotectedAsync(new PaymentRequested("ORD-003", Card, 15m));                            // legacy sender
await shop.PostAsync(new PaymentRequested("ORD-004", Card, 9999m), keys.Protector(KeyStore.Stolen));
await shop.PostAsync(new PaymentRequested("ORD-005", Card, 42m), keys.Protector(KeyStore.November));
await table.TamperWithNewestRowAsync();                                                                 // edits ORD-005

Checklist.Section("1. What the table holds");
var queued = await table.ReadAsync(QueueInspectionState.Pending);
var encrypted = queued.Where(m => m.IsProtected).ToList();
Console.WriteLine($"  {queued[0].Preview}");
checks.Check(queued.Count == 5, $"5 messages are waiting ({queued.Count})");
checks.Check(encrypted.Count == 4 && encrypted.All(m => !m.Contains(Card)), "the 4 protected rows hold no card number, only ciphertext");
checks.Check(queued[0].KeyId == KeyStore.October && queued[1].KeyId == KeyStore.November, "each names its key id (rotation)");
checks.Check(queued[0].MessageType == "sample.protection.payment-requested", "the message type stays readable");

// --- Billing starts with both keys of the rotation and processes the queue ---

Console.WriteLine();
Console.WriteLine("Billing starts");
var billingKeys = keys.Protector(KeyStore.November, KeyStore.October);
var ledger = await BillingService.RunUntilQueueIsEmptyAsync(table, billingKeys, args);

Checklist.Section("2. Key rotation");
checks.Check(ledger.Orders.SequenceEqual(["ORD-001", "ORD-002"]), $"billing charged the payments under both keys ({string.Join(", ", ledger.Orders)})");
checks.Check(ledger.Cards.All(c => c == Card), "and saw the decrypted card number");

// The order id is inside the encrypted payload, so the dead letters are told apart by position (oldest first).
Checklist.Section("3-5. Refused messages are dead-lettered");
var failed = await table.ReadAsync(QueueInspectionState.Failed);
var (legacy, unknownKey, edited) = (failed.ElementAtOrDefault(0), failed.ElementAtOrDefault(1), failed.ElementAtOrDefault(2));
checks.Check(legacy?.Reason == DeadLetterReasons.PayloadNotProtected, $"plaintext from the legacy sender: {legacy?.Reason}");
checks.Check(unknownKey?.Reason == DeadLetterReasons.PayloadUnprotectFailed, $"a key billing doesn't have: {unknownKey?.Reason}");
checks.Check(edited?.Reason == DeadLetterReasons.PayloadUnprotectFailed, $"a payload edited in the table: {edited?.Reason}");
checks.Check(unknownKey is { IsProtected: true } && !unknownKey.Contains(Card) && edited is { IsProtected: true } && !edited.Contains(Card),
    "the dead-lettered protected messages are still encrypted");

return checks.Finish();
