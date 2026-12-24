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
import java.util.List;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/** Reads only an ambiguous bridge's forwarding call, without loading any types referenced in its bytecode. */
final class BridgeTarget extends ClassVisitor {
    private final Method bridge;
    private final String owner;
    private String targetDescriptor;
    private boolean ambiguous;

    private BridgeTarget(final Method bridge) {
        super(Opcodes.ASM9);
        this.bridge = bridge;
        owner = Type.getInternalName(bridge.getDeclaringClass());
    }

    static Method resolve(final Method bridge, final List<Method> implementations) {
        final BridgeTarget visitor = new BridgeTarget(bridge);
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
                // javac uses invokespecial for an inherited implementation. Ignore static unboxing helpers.
                if (name.equals(targetName) && (opcode == Opcodes.INVOKESPECIAL || (opcode != Opcodes.INVOKESTATIC && owner.equals(targetOwner)))) {
                    ambiguous |= targetDescriptor != null && !targetDescriptor.equals(target);
                    targetDescriptor = target;
                }
            }
        };
    }
}
