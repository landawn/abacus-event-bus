/*
 * Copyright (C) 2016 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.eventbus;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/** Reads only an ambiguous bridge's forwarding call, without loading any types referenced in its bytecode. */
final class BridgeTarget extends ClassVisitor {
    private final Method bridge;
    private final String owner;
    /** Internal names mapped to the already-loaded classes and interfaces that the bridge can name as its target owner. */
    private final Map<String, Class<?>> targetOwners = new HashMap<>();
    private String targetDescriptor;
    private Class<?> targetOwnerClass;
    private boolean sawInvokeSpecial;
    private boolean sawVirtualOrInterface;
    private boolean ambiguous;

    private BridgeTarget(final Method bridge, final Set<Class<?>> hierarchy) {
        super(Opcodes.ASM9);
        this.bridge = bridge;
        owner = Type.getInternalName(bridge.getDeclaringClass());
        // A forwarding call can name a subinterface or intermediate class that inherits the target.
        for (final Class<?> type : hierarchy) {
            targetOwners.put(Type.getInternalName(type), type);
        }
    }

    /** A super-call bypasses overriding methods on the receiver, even when its parameter narrows. */
    record Call(Method target, boolean special) {
    }

    /**
     * Matches the bridge's forwarding call against the candidate overloads.
     *
     * @param bridge the compiler-generated method to inspect
     * @param implementations the overloads that could receive the forwarded argument
     * @param hierarchy the bridge's declaring type and its supertypes
     * @return the overload and whether the bridge invokes it with {@code invokespecial}
     * @throws IllegalArgumentException if the class resource is unavailable, malformed or mismatched, or if a unique target cannot be identified
     */
    static Call resolve(final Method bridge, final List<Method> implementations, final Set<Class<?>> hierarchy) {
        final BridgeTarget visitor = new BridgeTarget(bridge, hierarchy);
        final String failure = "Cannot identify the overload invoked by " + bridge;
        try (InputStream stream = bridge.getDeclaringClass().getResourceAsStream("/" + visitor.owner + ".class")) {
            if (stream != null) {
                final ClassReader reader = new ClassReader(stream);
                if (visitor.owner.equals(reader.getClassName())) {
                    reader.accept(visitor, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
                }
            }
        } catch (final IOException | RuntimeException e) {
            throw new IllegalArgumentException(failure, e);
        }

        if (!visitor.ambiguous && visitor.targetDescriptor != null) {
            final Method selected = selectCandidate(implementations, visitor.targetDescriptor, visitor.sawInvokeSpecial ? visitor.targetOwnerClass : null,
                    visitor.sawInvokeSpecial ? null : visitor.targetOwnerClass);
            if (selected != null) {
                return new Call(selected, visitor.sawInvokeSpecial);
            }
        }
        // Guessing here can silently drop an annotated overload or deliver the same event twice.
        throw new IllegalArgumentException(failure);
    }

    /**
     * Selects the unique most specific candidate matching {@code targetDescriptor}.
     * When the bridge used {@code invokespecial}, candidates are restricted to supertypes of {@code specialOwner}
     * (so a super-call or explicit interface default call cannot resolve to an overriding or sibling method).
     * For virtual or interface dispatch, multiple entries in {@code implementations} can still share a descriptor
     * (for example, an inherited default method and its subinterface override when generic interfaces are degraded),
     * so we pick the most specific override (class over interface, subtype over supertype).
     */
    private static Method selectCandidate(final List<Method> implementations, final String targetDescriptor, final Class<?> specialOwner,
            final Class<?> observedOwner) {
        final List<Method> matches = new ArrayList<>(2);
        for (final Method implementation : implementations) {
            if (targetDescriptor.equals(Type.getMethodDescriptor(implementation))
                    && (specialOwner == null || implementation.getDeclaringClass().isAssignableFrom(specialOwner))) {
                matches.add(implementation);
            }
        }
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() == 1) {
            return matches.getFirst();
        }

        final List<Method> mostSpecific = mostSpecific(matches);
        if (mostSpecific.size() == 1) {
            return mostSpecific.getFirst();
        }

        // If unrelated default methods share the descriptor on a virtual/interface call, a consistent target owner
        // still identifies which interface hierarchy the bridge named.
        if (observedOwner != null) {
            final List<Method> narrowed = new ArrayList<>(mostSpecific.size());
            for (final Method candidate : mostSpecific) {
                if (candidate.getDeclaringClass().isAssignableFrom(observedOwner)) {
                    narrowed.add(candidate);
                }
            }
            if (narrowed.size() == 1) {
                return narrowed.getFirst();
            }
        }
        return null;
    }

    private static List<Method> mostSpecific(final List<Method> candidates) {
        final List<Method> result = new ArrayList<>(candidates.size());
        for (final Method candidate : candidates) {
            final Class<?> declaring = candidate.getDeclaringClass();
            final boolean isInterface = declaring.isInterface();
            boolean overridden = false;
            for (final Method other : candidates) {
                final Class<?> otherClass = other.getDeclaringClass();
                if (declaring != otherClass && (declaring.isAssignableFrom(otherClass) || (isInterface && !otherClass.isInterface()))) {
                    overridden = true;
                    break;
                }
            }
            if (!overridden) {
                result.add(candidate);
            }
        }
        return result;
    }

    @Override
    public MethodVisitor visitMethod(final int access, final String name, final String descriptor, final String signature, final String[] exceptions) {
        if ((access & Opcodes.ACC_BRIDGE) == 0 || !name.equals(bridge.getName()) || !descriptor.equals(Type.getMethodDescriptor(bridge))) {
            return null;
        }

        final int expectedArity = bridge.getParameterCount();
        return new MethodVisitor(Opcodes.ASM9) {
            @Override
            public void visitMethodInsn(final int opcode, final String targetOwner, final String targetName, final String target, final boolean isInterface) {
                // Accept invokespecial, invokevirtual and invokeinterface within the hierarchy with matching arity.
                // Checking arity ignores non-static unboxing helpers (e.g. Kotlin's Number.intValue()I on a Number subclass
                // whose handler is named intValue) as well as static unboxing helpers.
                final Class<?> resolvedOwner = targetOwners.get(targetOwner);
                if (opcode != Opcodes.INVOKESTATIC && name.equals(targetName) && resolvedOwner != null && Type.getArgumentCount(target) == expectedArity) {
                    if (targetDescriptor != null && !targetDescriptor.equals(target)) {
                        ambiguous = true;
                    }
                    if (opcode == Opcodes.INVOKESPECIAL) {
                        // Mixing invokespecial with virtual dispatch or two distinct invokespecial owners is ambiguous.
                        if (sawVirtualOrInterface || (sawInvokeSpecial && targetOwnerClass != resolvedOwner)) {
                            ambiguous = true;
                        }
                        sawInvokeSpecial = true;
                        targetOwnerClass = resolvedOwner;
                    } else {
                        if (sawInvokeSpecial) {
                            ambiguous = true;
                        }
                        if (!sawVirtualOrInterface) {
                            targetOwnerClass = resolvedOwner;
                        } else if (targetOwnerClass != resolvedOwner) {
                            targetOwnerClass = null;
                        }
                        sawVirtualOrInterface = true;
                    }
                    targetDescriptor = target;
                }
            }
        };
    }
}
