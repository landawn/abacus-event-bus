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
import java.util.HashSet;
import java.util.List;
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
    /** Internal names of the classes and interfaces that the bridge can name as the owner of its target. */
    private final Set<String> targetOwners = new HashSet<>();
    private String targetDescriptor;
    private boolean ambiguous;

    private BridgeTarget(final Method bridge, final Set<Class<?>> hierarchy) {
        super(Opcodes.ASM9);
        this.bridge = bridge;
        owner = Type.getInternalName(bridge.getDeclaringClass());
        // A forwarding call can name a subinterface or intermediate class that inherits the target.
        for (final Class<?> type : hierarchy) {
            targetOwners.add(Type.getInternalName(type));
        }
    }

    /**
     * Matches the bridge's forwarding descriptor against the candidate overloads.
     *
     * @param bridge the compiler-generated method to inspect
     * @param implementations the overloads that could receive the forwarded argument
     * @param hierarchy the bridge's declaring type and its supertypes
     * @return the overload called by the bridge
     * @throws IllegalArgumentException if the class resource is unavailable or the target cannot be identified
     */
    static Method resolve(final Method bridge, final List<Method> implementations, final Set<Class<?>> hierarchy) {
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
            for (final Method implementation : implementations) {
                if (visitor.targetDescriptor.equals(Type.getMethodDescriptor(implementation))) {
                    return implementation;
                }
            }
        }
        // Guessing here can silently drop an annotated overload or deliver the same event twice.
        throw new IllegalArgumentException(failure);
    }

    @Override
    public MethodVisitor visitMethod(final int access, final String name, final String descriptor, final String signature, final String[] exceptions) {
        if ((access & Opcodes.ACC_BRIDGE) == 0 || !name.equals(bridge.getName()) || !descriptor.equals(Type.getMethodDescriptor(bridge))) {
            return null;
        }

        return new MethodVisitor(Opcodes.ASM9) {
            @Override
            public void visitMethodInsn(final int opcode, final String targetOwner, final String targetName, final String target, final boolean isInterface) {
                // Accept invokespecial, invokevirtual and invokeinterface within the hierarchy. Ignore static unboxing helpers.
                if (opcode != Opcodes.INVOKESTATIC && name.equals(targetName) && targetOwners.contains(targetOwner)) {
                    ambiguous |= targetDescriptor != null && !targetDescriptor.equals(target);
                    targetDescriptor = target;
                }
            }
        };
    }
}
