package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.defineWithResource;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;

/** Checks which handler type variables can be recovered from their declaring scope. */
@Tag("unit")
public class CapturedTypeVariableTest extends TestBase {

    @Test
    void isLostBy_whenGenericConstructorDeclaresRecursiveBound_findsItAndIgnoresThrowsClause() throws Exception {
        Object listener = new ConstructorScope(1).listener;
        Method generic = listener.getClass().getMethod("on", Number.class);
        Method plain = listener.getClass().getMethod("on", String.class);

        assertFalse(CapturedTypeVariable.isLostBy(generic));
        assertFalse(CapturedTypeVariable.isLostBy(plain));
    }

    @Test
    void isLostBy_whenInnerListenerUsesOuterVariable_resolvesItThroughMemberClass() throws Exception {
        Method handler = Owner.Listener.class.getMethod("on", Number.class);

        assertFalse(CapturedTypeVariable.isLostBy(handler));
    }

    @Test
    void isLostBy_whenClassSignatureWasStripped_allowsRoutingByHandlerDescriptor() throws Exception {
        Class<?> listener = listenerWithoutClassSignature();

        assertFalse(CapturedTypeVariable.isLostBy(listener.getMethod("on", Number.class)));
        Object instance = listener.getConstructor().newInstance();
        EventBus bus = EventBus.create().register(instance);
        bus.post("ignored").post(7);

        assertFalse(bus.hasSubscribers(String.class));
        assertEquals(List.of(7), listener.getField("events").get(instance));
    }

    @Test
    void isLostBy_whenClassLoaderReturnsAnotherClassFile_rejectsUnrelatedSignature() throws Exception {
        // A loader can define a class itself but delegate resource lookup to a different source.
        byte[] bytes = rewriteFixture(ClassScope.class, writer -> writer);
        byte[] unrelated = rewriteFixture(Owner.class, writer -> writer);
        Class<?> listener = defineWithResource(Type.getInternalName(ClassScope.class), bytes, unrelated);

        assertTrue(CapturedTypeVariable.isLostBy(listener.getMethod("on", Number.class)));
    }

    @Test
    void isLostBy_whenSameNameClassFileOmitsMethod_failsClosed() throws Exception {
        // A stale same-name .class resource missing the declared handler method must fail closed instead of treating it as non-generic.
        byte[] actual = rewriteFixture(ClassScope.class, writer -> writer);
        byte[] withoutMethod = rewriteFixture(ClassScope.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                return name.equals("on") ? null : super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        });
        Class<?> listener = defineWithResource(Type.getInternalName(ClassScope.class), actual, withoutMethod);

        assertTrue(CapturedTypeVariable.isLostBy(listener.getMethod("on", Number.class)));
    }

    @Test
    void isLostBy_whenMethodTypeParameterBoundsCapturedVariableFromUnavailableEnclosingMethod_returnsTrue() throws Exception {
        Class<?> anonymous = MissingEnclosingMethodScope.make(1, null).getClass();
        assertFalse(CapturedTypeVariable.isLostBy(anonymous.getMethod("on", Number.class)));

        ClassLoader loader = fixtureLoader(OptionalElement.class, MissingEnclosingMethodScope.class, anonymous);
        Class<?> reloadedAnonymous = loader.loadClass(anonymous.getName());
        assertTrue(CapturedTypeVariable.isLostBy(reloadedAnonymous.getMethod("on", Number.class)));
    }

    @Test
    void isLostBy_whenMethodTypeParameterHasCyclicDirectBound_terminatesAndReturnsFalse() throws Exception {
        byte[] bytes = rewriteFixture(CyclicMethodScope.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                String rewritten = name.equals("on") ? "<T:TT;>(TT;)V" : signature;
                return super.visitMethod(access, name, descriptor, rewritten, exceptions);
            }
        });
        Class<?> listener = defineWithResource(Type.getInternalName(CyclicMethodScope.class), bytes, bytes);

        assertFalse(CapturedTypeVariable.isLostBy(listener.getMethod("on", Number.class)));
    }

    static class OptionalElement {
    }

    static class MissingEnclosingMethodScope {
        static <T extends Number> Object make(T initial, OptionalElement missing) {
            return new Object() {
                public <U extends T> void on(U value) {
                }
            };
        }
    }

    public static class CyclicMethodScope {
        public <T extends Number> void on(T value) {
        }
    }

    static class ConstructorScope {
        final Object listener;

        <T extends Number & Comparable<T>> ConstructorScope(T initial) {
            listener = new Object() {
                public <X extends Exception> void on(T value) throws X {
                }

                public void on(String value) {
                }
            };
        }
    }

    static class Owner<T extends Number> implements Consumer<T> {
        @Override
        public void accept(T value) {
        }

        class Listener {
            public void on(T value) {
                accept(value);
            }
        }
    }

    public static class ClassScope<T extends Number> {
        public final List<Object> events = new ArrayList<>();

        @Subscribe
        public void on(T event) {
            events.add(event);
        }
    }

    private static Class<?> listenerWithoutClassSignature() throws Exception {
        // A bytecode processor can preserve the handler signature while stripping the class's
        // generic signature and nesting information. No enclosing method supplied this variable.
        byte[] bytes = rewriteFixture(ClassScope.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visit(int version, int access, String name, String signature, String superName, String[] interfaces) {
                super.visit(version, access, name, null, superName, interfaces);
            }

            @Override
            public void visitInnerClass(String name, String outerName, String innerName, int access) {
                // Omit the InnerClasses attribute.
            }
        });
        return defineWithResource(Type.getInternalName(ClassScope.class), bytes, bytes);
    }
}
