package me.waldemar.mqworkbench.http;

import me.waldemar.mqworkbench.codec.BadInput;
import me.waldemar.mqworkbench.responder.JournalEntry;
import me.waldemar.mqworkbench.responder.JournalEntry.DeliveryOutcome;
import me.waldemar.mqworkbench.responder.JournalEntry.JournalReply;
import me.waldemar.mqworkbench.responder.JournalEntry.JournalRequest;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Фильтры журнала респондера: найти доставку своего сообщения среди чужих. */
class ResponderRoutesTest {

    private static final String A = "AA".repeat(24);
    private static final String B = "BB".repeat(24);
    private static final String C = "CC".repeat(24);

    private static JournalEntry entry(long seq, DeliveryOutcome outcome, String msgId, String corrId,
                                      String replyCorrId) {
        JournalRequest request = new JournalRequest(msgId, corrId, "REQUEST", null, null, null, 0, null);
        JournalReply reply = replyCorrId == null ? null
                : new JournalReply("R", null, C, replyCorrId, "REPLY", null, 0, null);
        return new JournalEntry(seq, "2026-12-08T10:00:00Z", outcome, 1, "op", request, null, reply, null);
    }

    private static final List<JournalEntry> JOURNAL = List.of(
            entry(3, DeliveryOutcome.REPLIED, A, "00".repeat(24), A),
            entry(2, DeliveryOutcome.STUB_ERROR, B, "00".repeat(24), null),
            entry(1, DeliveryOutcome.GAVE_UP, C, B, null));

    private static List<Long> seqs(Predicate<JournalEntry> filter) {
        return JOURNAL.stream().filter(filter).map(JournalEntry::seq).toList();
    }

    @Test
    void filtersByMessageIdCorrelationIdAndOutcome() {
        assertEquals(List.of(3L, 2L, 1L), seqs(ResponderRoutes.journalFilter(null, null, null)));
        assertEquals(List.of(2L), seqs(ResponderRoutes.journalFilter("bb".repeat(24), null, null)),
                "MsgId in any case");
        assertEquals(List.of(2L), seqs(ResponderRoutes.journalFilter("ID:" + B, null, null)), "JMS form");
        // CorrelId — запроса или ответа: ответ на A коррелирован по его MsgId
        assertEquals(List.of(3L), seqs(ResponderRoutes.journalFilter(null, A, null)));
        assertEquals(List.of(1L), seqs(ResponderRoutes.journalFilter(null, B, null)));
        assertEquals(List.of(2L, 1L), seqs(ResponderRoutes.journalFilter(null, null, "stub_error, GAVE_UP")));
        assertEquals(List.of(), seqs(ResponderRoutes.journalFilter(A, null, "STUB_ERROR")), "filters combine");
    }

    @Test
    void aMistypedOutcomeIsRejectedWithAHint() {
        BadInput e = assertThrows(BadInput.class, () -> ResponderRoutes.journalFilter(null, null, "REPLYED"));
        assertTrue(e.getMessage().contains("Did you mean REPLIED?"), e.getMessage());
        assertThrows(BadInput.class, () -> ResponderRoutes.journalFilter("xyz", null, null));
    }
}
