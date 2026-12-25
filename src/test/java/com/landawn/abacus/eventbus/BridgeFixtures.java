package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.defineWithResource;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;

import java.util.Base64;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/** Compiler-generated callback shapes and bytecode transformations used by bridge tests. */
final class BridgeFixtures {
    private BridgeFixtures() {
    }

    /**
     * Bytecode as kotlinc and scalac emit it for a callback bound to Int. javac cannot produce this shape:
     * <pre>{@code
     * public class UnboxingSubscriber implements Subscriber<Integer> {
     *     public int calls;
     *     @Subscribe public void on(int event) { calls++; }
     *     public synthetic bridge void on(Object event) { on(((Integer) event).intValue()); }
     * }
     * }</pre>
     */
    static final String UNBOXING_SUBSCRIBER = """
            yv66vgAAAEEAHwEAElVuYm94aW5nU3Vic2NyaWJlcgcAAQEABWNhbGxzAQABSQEABjxpbml0PgEAAygpVgEAEGphdmEvbGFuZy9PYmplY3QHAAcMAAUABgoA
            CAAJAQACb24BAAQoSSlWDAADAAQJAAIADQEAFShMamF2YS9sYW5nL09iamVjdDspVgEAEWphdmEvbGFuZy9JbnRlZ2VyBwAQAQAIaW50VmFsdWUBAAMoKUkM
            ABIAEwoAEQAUDAALAAwKAAIAFgEAJmNvbS9sYW5kYXduL2FiYWN1cy9ldmVudGJ1cy9TdWJzY3JpYmVyBwAYAQAEQ29kZQEAGVJ1bnRpbWVWaXNpYmxlQW5u
            b3RhdGlvbnMBACdMY29tL2xhbmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZTsBAAlTaWduYXR1cmUBAE9MamF2YS9sYW5nL09iamVjdDtMY29tL2xh
            bmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZXI8TGphdmEvbGFuZy9JbnRlZ2VyOz47ACEAAgAIAAEAGQABAAEAAwAEAAAAAwABAAUABgABABoAAAAR
            AAEAAQAAAAUqtwAKsQAAAAAAAQALAAwAAgAbAAAABgABABwAAAAaAAAAFwADAAIAAAALKlm0AA4EYLUADrEAAAAAEEEACwAPAAEAGgAAABgAAgACAAAADCor
            wAARtgAVtgAXsQAAAAAAAQAdAAAAAgAe
            """;

    /** Like {@link #UNBOXING_SUBSCRIBER}, but scalac erases the type argument: {@code implements Subscriber<Object>}. */
    static final String SCALA_UNBOXING_SUBSCRIBER = """
            yv66vgAAAEEAHwEAF1NjYWxhVW5ib3hpbmdTdWJzY3JpYmVyBwABAQAFY2FsbHMBAAFJAQAGPGluaXQ+AQADKClWAQAQamF2YS9sYW5nL09iamVjdAcABwwA
            BQAGCgAIAAkBAAJvbgEABChJKVYMAAMABAkAAgANAQAVKExqYXZhL2xhbmcvT2JqZWN0OylWAQARamF2YS9sYW5nL0ludGVnZXIHABABAAhpbnRWYWx1ZQEA
            AygpSQwAEgATCgARABQMAAsADAoAAgAWAQAmY29tL2xhbmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZXIHABgBAARDb2RlAQAZUnVudGltZVZpc2li
            bGVBbm5vdGF0aW9ucwEAJ0xjb20vbGFuZGF3bi9hYmFjdXMvZXZlbnRidXMvU3Vic2NyaWJlOwEACVNpZ25hdHVyZQEATkxqYXZhL2xhbmcvT2JqZWN0O0xj
            b20vbGFuZGF3bi9hYmFjdXMvZXZlbnRidXMvU3Vic2NyaWJlcjxMamF2YS9sYW5nL09iamVjdDs+OwAhAAIACAABABkAAQABAAMABAAAAAMAAQAFAAYAAQAa
            AAAAEQABAAEAAAAFKrcACrEAAAAAAAEACwAMAAIAGwAAAAYAAQAcAAAAGgAAABcAAwACAAAACypZtAAOBGC1AA6xAAAAABBBAAsADwABABoAAAAYAAIAAgAA
            AAwqK8AAEbYAFbYAF7EAAAAAAAEAHQAAAAIAHg==
            """;

    static Object unboxingSubscriber(String name, String fixture) throws Exception {
        byte[] bytes = Base64.getMimeDecoder().decode(fixture);
        Class<?> type = new ClassLoader(BridgeFixtures.class.getClassLoader()) {
            Class<?> define() {
                return defineClass(name, bytes, 0, bytes.length);
            }
        }.define();
        return type.getConstructor().newInstance();
    }

    /** javac cannot emit an unboxing bridge. Add an unrelated overload to each compiler's bridge fixture. */
    static Object overloadedSubscriber(String fixture, String descriptor, boolean exposeBytecode) throws Exception {
        ClassReader reader = new ClassReader(Base64.getMimeDecoder().decode(fixture));
        ClassWriter writer = new ClassWriter(reader, 0);
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visitEnd() {
                MethodVisitor overload = visitMethod(Opcodes.ACC_PUBLIC, "on", descriptor, null, null);
                overload.visitCode();
                overload.visitInsn(Opcodes.RETURN);
                overload.visitMaxs(0, 3);
                overload.visitEnd();
                super.visitEnd();
            }
        }, 0);
        return defineWithResource(reader.getClassName(), writer.toByteArray(), exposeBytecode).getConstructor().newInstance();
    }

    /**
     * Turns a fixture's {@code on(Object)} into the unboxing bridge kotlinc emits for {@code Subscriber<Int>}. The source
     * implements {@code Subscriber<Object>} so that javac accepts a handwritten {@code on(Object)} beside {@code on(int)}.
     */
    static byte[] kotlinUnboxingBridge(Class<?> fixture) throws Exception {
        return rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visit(int version, int access, String name, String signature, String superName, String[] interfaces) {
                super.visit(version, access, name, signature.replace("Subscriber<Ljava/lang/Object;>", "Subscriber<Ljava/lang/Integer;>"), superName,
                        interfaces);
            }

            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                if (name.equals("on") && descriptor.equals("(Ljava/lang/Object;)V")) {
                    access |= Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC;
                }
                return super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        });
    }

    /** Mark the Object and Number entry points as bridges while retaining javac's method bodies and stack maps. */
    static byte[] forwardingBridges(Class<?> fixture) throws Exception {
        return rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                if (descriptor.equals("(Ljava/lang/Object;)V") || descriptor.equals("(Ljava/lang/Number;)V")) {
                    access |= Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC;
                }
                return super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        });
    }

    /**
     * Fixes how the fixture's bridge calls the method it inherits, whichever compiler built this suite. javac emits
     * {@code invokespecial}, which bypasses an override in a subclass. The Eclipse compiler emits {@code invokevirtual}.
     */
    static byte[] inheritedBridgeCall(Class<?> fixture, boolean superCall) throws Exception {
        String owner = Type.getInternalName(superCall ? fixture.getSuperclass() : fixture);
        return rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                MethodVisitor method = super.visitMethod(access, name, descriptor, signature, exceptions);
                return (access & Opcodes.ACC_BRIDGE) == 0 ? method : new MethodVisitor(Opcodes.ASM9, method) {
                    @Override
                    public void visitMethodInsn(int opcode, String ignored, String target, String targetDescriptor, boolean isInterface) {
                        super.visitMethodInsn(superCall ? Opcodes.INVOKESPECIAL : Opcodes.INVOKEVIRTUAL, owner, target, targetDescriptor, false);
                    }
                };
            }
        });
    }

    /** Replaces a concrete callback with the missing or invalid method supplied by a stale implementation. */
    static Object incompleteImplementation(Class<?> fixture, int flags, String descriptor) throws Exception {
        byte[] bytes = rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                // Drop both the implementation and javac's forwarding bridge.
                return name.equals("on") ? null : super.visitMethod(access, name, descriptor, signature, exceptions);
            }

            @Override
            public void visitEnd() {
                if (descriptor != null) {
                    MethodVisitor method = super.visitMethod(Opcodes.ACC_PUBLIC | flags, "on", descriptor, null, null);
                    if ((flags & Opcodes.ACC_ABSTRACT) == 0) {
                        method.visitCode();
                        if (descriptor.endsWith("V")) {
                            method.visitInsn(Opcodes.RETURN);
                        } else {
                            method.visitInsn(Opcodes.ACONST_NULL);
                            method.visitInsn(Opcodes.ARETURN);
                        }
                        method.visitMaxs(1, 2);
                    }
                    method.visitEnd();
                }
                super.visitEnd();
            }
        });
        return defineWithResource(Type.getInternalName(fixture), bytes, true).getConstructor().newInstance();
    }

    /**
     * Gives a fixture the bridges that the Eclipse compiler generates. This suite is normally compiled by javac, which
     * repeats an inherited on(Object) bridge in every subclass and calls inherited methods with invokespecial.
     *
     * @param target the type named as owner of the bridged method, or {@code null} to only drop the class's own bridge
     */
    static Object withEclipseBridge(Class<?> fixture, Class<?> target, Class<?> parameter) throws Exception {
        return withEclipseBridge(fixture, target, parameter, Object.class);
    }

    static Object withEclipseBridge(Class<?> fixture, Class<?> target, Class<?> parameter, Class<?> omitted) throws Exception {
        String name = Type.getInternalName(fixture);
        String omittedDescriptor = Type.getMethodDescriptor(Type.VOID_TYPE, Type.getType(omitted));
        byte[] bytes = rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String method, String descriptor, String signature, String[] exceptions) {
                boolean ownBridge = (access & Opcodes.ACC_BRIDGE) != 0 && method.equals("on") && descriptor.equals(omittedDescriptor);
                return ownBridge ? null : super.visitMethod(access, method, descriptor, signature, exceptions);
            }

            @Override
            public void visitEnd() {
                if (target != null) {
                    MethodVisitor bridge = super.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC, "on", "(Ljava/lang/Object;)V",
                            null, null);
                    bridge.visitCode();
                    bridge.visitVarInsn(Opcodes.ALOAD, 0);
                    bridge.visitVarInsn(Opcodes.ALOAD, 1);
                    bridge.visitTypeInsn(Opcodes.CHECKCAST, Type.getInternalName(parameter));
                    bridge.visitMethodInsn(target.isInterface() ? Opcodes.INVOKEINTERFACE : Opcodes.INVOKEVIRTUAL, Type.getInternalName(target), "on",
                            Type.getMethodDescriptor(Type.VOID_TYPE, Type.getType(parameter)), target.isInterface());
                    bridge.visitInsn(Opcodes.RETURN);
                    bridge.visitMaxs(2, 2);
                    bridge.visitEnd();
                }
                super.visitEnd();
            }
        });
        return defineWithResource(name, bytes, true).getConstructor().newInstance();
    }
}
