package tech.ytsaurus.flow.internal.request.mapper;

import java.util.List;

import NYT.NFlow.NProto.Visit.TVisit;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import tech.ytsaurus.client.rows.UnversionedRow;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.flow.row.codec.CodecRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class VisitProtoMapperTest {
    @Test
    void preservesOptionalUnsignedBound() {
        var codec = CodecRegistry.DEFAULT.getKeyCodec();
        var mapper = new VisitProtoMapper(TableSchema.builder().build(), codec);
        var visit = TVisit.newBuilder()
                .setMessageId("v")
                .setStreamId(ByteString.copyFromUtf8("visits"))
                .setSystemTimestamp(1L)
                .setKey(codec.encode(new UnversionedRow(List.of())));
        assertNull(mapper.fromProto(visit.build()).getTimestampUpperBound());
        for (long bound : new long[]{0L, -1L}) {
            var decoded = mapper.fromProto(visit.setTimestampUpperBound(bound).build());
            assertEquals(Long.valueOf(bound), decoded.getTimestampUpperBound());
        }
    }
}
