/*
 * Copyright (c) 2006-2025 Chris Collins
 */
package com.hitorro.mesh.streaming.nats;

import com.hitorro.jsontypesystem.JVS;
import com.hitorro.jsontypesystem.Type;
import com.hitorro.streams.nats.NatsJetStreamSource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NatsJetStreamLocalTableTest {

    private final Type type = mock(Type.class);
    private final NatsJetStreamSource source = mock(NatsJetStreamSource.class);

    private NatsJetStreamLocalTable table() {
        return new NatsJetStreamLocalTable("events", type, "p0", source);
    }

    @Test
    void accessorsReturnConstructorArguments() {
        NatsJetStreamLocalTable t = table();
        assertThat(t.name()).isEqualTo("events");
        assertThat(t.type()).isSameAs(type);
        assertThat(t.partitionKey()).isEqualTo("p0");
    }

    @Test
    void openScanDelegatesToSourceJvsIterator() {
        JVS a = mock(JVS.class);
        JVS b = mock(JVS.class);
        Iterator<JVS> it = List.of(a, b).iterator();
        when(source.asJvsIterator()).thenReturn(it);

        Iterator<JVS> scan = table().openScan();
        List<JVS> rows = new ArrayList<>();
        scan.forEachRemaining(rows::add);

        assertThat(rows).containsExactly(a, b);
        verify(source, times(1)).asJvsIterator();
    }

    @Test
    void openScanDoesNotCloseSource() {
        when(source.asJvsIterator()).thenReturn(List.<JVS>of().iterator());
        table().openScan();
        verify(source, never()).close();
    }

    @Test
    void closeClosesUnderlyingSource() {
        table().close();
        verify(source, times(1)).close();
    }

    @Test
    void tryWithResourcesClosesSource() {
        try (NatsJetStreamLocalTable t = table()) {
            assertThat(t.name()).isEqualTo("events");
        }
        verify(source, times(1)).close();
    }
}
