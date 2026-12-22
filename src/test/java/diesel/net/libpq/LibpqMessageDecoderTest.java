package diesel.net.libpq;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that {@link LibpqMessageDecoder#decodeMessages(DataInputStream)} terminates on EOF
 * and preserves error propagation for malformed messages.
 */
@Tag("network")
class LibpqMessageDecoderTest {

    @Test
    void decodeMessagesStopsAtCleanEof() throws IOException {
        byte[] first = LibpqProtocol.encodeMessage((byte) 'Q', "SELECT 1".getBytes(StandardCharsets.UTF_8));
        byte[] second = LibpqProtocol.encodeMessage((byte) 'Z', new byte[] {'I'});
        byte[] stream = new byte[first.length + second.length];
        System.arraycopy(first, 0, stream, 0, first.length);
        System.arraycopy(second, 0, stream, first.length, second.length);

        List<LibpqMessage> messages = LibpqMessageDecoder.decodeMessages(new DataInputStream(
                new ByteArrayInputStream(stream)));

        assertEquals(2, messages.size());
        assertEquals('Q', messages.get(0).getType());
        assertEquals("SELECT 1", messages.get(0).parseString(0));
        assertEquals('Z', messages.get(1).getType());
        assertEquals('I', messages.get(1).parseByte(0));
    }

    @Test
    void decodeMessagesReturnsEmptyListForEmptyInput() throws IOException {
        List<LibpqMessage> messages = LibpqMessageDecoder.decodeMessages(new DataInputStream(
                new ByteArrayInputStream(new byte[0])));

        assertTrue(messages.isEmpty());
    }

    @Test
    void decodeMessagesReturnsCompleteMessagesBeforePartialHeader() throws IOException {
        byte[] first = LibpqProtocol.encodeMessage((byte) 'Q', "SELECT 2".getBytes(StandardCharsets.UTF_8));
        byte[] stream = new byte[first.length + 3];
        System.arraycopy(first, 0, stream, 0, first.length);
        stream[first.length] = 'Q';
        stream[first.length + 1] = 0;
        stream[first.length + 2] = 0;

        List<LibpqMessage> messages = LibpqMessageDecoder.decodeMessages(new DataInputStream(
                new ByteArrayInputStream(stream)));

        assertEquals(1, messages.size());
        assertEquals('Q', messages.get(0).getType());
        assertEquals("SELECT 2", messages.get(0).parseString(0));
    }

    @Test
    void decodeMessagesPropagatesNonEofIOException() {
        byte[] invalidLength = new byte[] {'Q', 0, 0, 0, 3};

        IOException ex = assertThrows(IOException.class, () -> LibpqMessageDecoder.decodeMessages(
                new DataInputStream(new ByteArrayInputStream(invalidLength))));

        assertEquals("Invalid message length: 3", ex.getMessage());
    }

    @Test
    void decodeMessagesStopsOnEofSignallingIOException() throws IOException {
        byte[] first = LibpqProtocol.encodeMessage((byte) 'Z', new byte[] {'I'});
        ByteArrayInputStream delegate = new ByteArrayInputStream(first);
        InputStream eofWithMessage = new InputStream() {
            @Override
            public int read() throws IOException {
                int value = delegate.read();
                if (value == -1) {
                    throw new IOException("EOF reached");
                }
                return value;
            }
        };

        List<LibpqMessage> messages = LibpqMessageDecoder.decodeMessages(new DataInputStream(eofWithMessage));

        assertEquals(1, messages.size());
        assertEquals('Z', messages.get(0).getType());
    }
}
