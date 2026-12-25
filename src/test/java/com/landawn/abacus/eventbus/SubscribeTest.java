package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.reflect.Method;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class SubscribeTest extends TestBase {

    @Test
    void annotation_whenGeneratingJavadoc_exposesHandlerSettings() {
        assertTrue(Subscribe.class.isAnnotationPresent(Documented.class));
    }

    @Test
    void annotation_whenInspected_hasRuntimeRetention() {
        Retention retention = Subscribe.class.getAnnotation(Retention.class);
        assertNotNull(retention);
        assertEquals(RetentionPolicy.RUNTIME, retention.value());
    }

    @Test
    void annotation_whenInspected_targetsMethodsOnly() {
        Target target = Subscribe.class.getAnnotation(Target.class);
        assertNotNull(target);
        assertArrayEquals(new ElementType[] { ElementType.METHOD }, target.value());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(textBlock = """
            # fixture    mode                  strict sticky id      interval deduplicate
            defaults,    DEFAULT,              false, false, '',     0,       false
            configured,  THREAD_POOL_EXECUTOR, true,  true,  testId, 5000,    true
            """)
    void annotation_whenReadingHandlerSettings_preservesDefaultsAndOverrides(String fixture, ThreadMode mode, boolean strict, boolean sticky, String eventId,
            long intervalMillis, boolean deduplicate) throws NoSuchMethodException {
        Method method = AnnotationFixture.class.getDeclaredMethod(fixture, String.class);
        Subscribe annotation = method.getAnnotation(Subscribe.class);

        assertNotNull(annotation);
        assertEquals(Subscribe.class, annotation.annotationType());
        assertEquals(mode, annotation.threadMode());
        assertEquals(strict, annotation.strictEventType());
        assertEquals(sticky, annotation.sticky());
        assertEquals(eventId, annotation.eventId());
        assertEquals(intervalMillis, annotation.intervalMillis());
        assertEquals(deduplicate, annotation.deduplicate());
    }

    private static class AnnotationFixture {
        @Subscribe
        public void defaults(String event) {
        }

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, eventId = "testId", sticky = true, strictEventType = true, intervalMillis = 5000, deduplicate = true)
        public void configured(String event) {
        }
    }
}
