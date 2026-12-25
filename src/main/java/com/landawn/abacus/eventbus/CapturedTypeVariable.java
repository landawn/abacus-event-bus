/*
 * Copyright (C) 2026 HaiYang Li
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
import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.lang.reflect.GenericDeclaration;
import java.lang.reflect.Method;
import java.lang.reflect.TypeVariable;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.signature.SignatureReader;
import org.objectweb.asm.signature.SignatureVisitor;

/**
 * Tells whether a handler parameter depends on a type variable from outside a local or anonymous class whose
 * enclosing method or constructor cannot be loaded. Reflection reports the same missing type for {@code on(T)}
 * with such a variable and for an unrelated {@code on(List<Missing>)}. Only the signatures in the class files
 * distinguish them. Reading those loads none of the types they mention.
 */
final class CapturedTypeVariable {

    private CapturedTypeVariable() {
    }

    /**
     * Returns whether erasing the parameter of {@code handler} loses a bound supplied by an unavailable enclosing declaration.
     *
     * @param handler the single-parameter method whose generic parameter type or bound cannot be loaded
     * @return {@code true} if the parameter depends on such a declaration, or if the required class files or enclosing declarations cannot be inspected
     */
    static boolean isLostBy(final Method handler) {
        try {
            for (final String name : variablesOf(handler, null).direct) {
                if (isLost(name, handler, new HashSet<>(), true)) {
                    return true;
                }
            }
            return false;
        } catch (final IOException | RuntimeException | LinkageError e) {
            return true; // Guessing here can deliver events that the lost bound excludes.
        }
    }

    /**
     * Finds the declaration of {@code name} from the inside out, as reflection does, and optionally follows its bounds.
     * For a type variable used only as a type argument inside an intersection bound (for example {@code A} in
     * {@code <A extends T, U extends List<A> & OptionalInterface>}), JDK reflection resolves {@code A}'s declaration
     * via scope lookup without evaluating {@code A}'s bounds; {@code followBounds = false} mirrors that behavior so
     * reachable type arguments are not falsely rejected because of their own bounds.
     */
    private static boolean isLost(final String name, final GenericDeclaration start, final Set<TypeVariable<?>> visited, final boolean followBounds)
            throws IOException {
        for (GenericDeclaration scope = start; scope != null;) {
            for (final TypeVariable<?> variable : scope.getTypeParameters()) {
                if (variable.getName().equals(name)) {
                    if (followBounds && visited.add(variable)) { // <T extends Comparable<T>> mentions itself.
                        final VariableUse bounds = variablesOf(scope, name);
                        for (final String bound : bounds.direct) {
                            if (isLost(bound, scope, visited, true)) {
                                return true;
                            }
                        }
                        for (final String bound : bounds.nested) {
                            if (isLost(bound, scope, visited, false)) {
                                return true;
                            }
                        }
                    }
                    return false; // Any missing type is named by the bounds, not by an enclosing declaration.
                }
            }

            if (scope instanceof Executable executable) {
                scope = executable.getDeclaringClass();
                continue;
            }

            final Class<?> type = (Class<?>) scope;
            GenericDeclaration enclosing = null;
            if (type.isLocalClass() || type.isAnonymousClass()) {
                try {
                    enclosing = type.getEnclosingMethod();
                    if (enclosing == null) {
                        enclosing = type.getEnclosingConstructor();
                    }
                } catch (final TypeNotPresentException | LinkageError e) {
                    return true; // The variable is declared here or farther out. Reflection can reach neither.
                }
            }
            scope = enclosing == null ? type.getEnclosingClass() : enclosing;
        }
        return false;
    }

    /** Type variables referenced directly (determining erasure/bounds) versus as type arguments inside an intersection bound. */
    private record VariableUse(Set<String> direct, Set<String> nested) {
        static final VariableUse EMPTY = new VariableUse(Set.of(), Set.of());
    }

    /**
     * Returns the type variables that determine the erasure or the additional bounds of a type.
     *
     * @param declaration the declaration whose generic signature is read
     * @param variable the type parameter whose bounds are inspected, or {@code null} for the parameter of a handler
     * @return the direct and intersection-nested type variable names referenced by the signature
     * @throws IOException if the class file is missing, mismatched or does not contain {@code declaration}
     */
    private static VariableUse variablesOf(final GenericDeclaration declaration, final String variable) throws IOException {
        final Class<?> owner = declaration instanceof Executable executable ? executable.getDeclaringClass() : (Class<?>) declaration;
        final String signature = genericSignature(owner, declaration);
        if (signature == null) {
            return VariableUse.EMPTY; // Nothing generic was declared.
        }
        final Variables variables = new Variables(variable);
        new SignatureReader(signature).accept(variables);
        return variables.result();
    }

    private static String genericSignature(final Class<?> owner, final GenericDeclaration declaration) throws IOException {
        final String internalName = Type.getInternalName(owner);
        try (InputStream stream = owner.getResourceAsStream("/" + internalName + ".class")) {
            if (stream == null) {
                throw new IOException("No class file for " + owner.getName());
            }
            final ClassReader reader = new ClassReader(stream);
            if (!internalName.equals(reader.getClassName())) {
                throw new IOException("Unexpected class file for " + owner.getName());
            }
            final SignatureFinder finder = new SignatureFinder(declaration);
            reader.accept(finder, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
            if (!finder.found) {
                // Fail closed if a stale/mismatched same-name class file omits the declared method or constructor.
                throw new IOException("Declaration not found in class file for " + owner.getName());
            }
            return finder.result;
        }
    }

    /** Finds the generic signature of a class, or of one of its methods or constructors. */
    private static final class SignatureFinder extends ClassVisitor {
        private final String memberName;
        private final String memberDescriptor;
        private boolean found;
        private String result;

        SignatureFinder(final GenericDeclaration declaration) {
            super(Opcodes.ASM9);
            if (declaration instanceof Method method) {
                memberName = method.getName();
                memberDescriptor = Type.getMethodDescriptor(method);
            } else if (declaration instanceof Constructor<?> constructor) {
                memberName = "<init>";
                memberDescriptor = Type.getConstructorDescriptor(constructor);
            } else {
                memberName = null;
                memberDescriptor = null;
            }
        }

        @Override
        public void visit(final int version, final int access, final String name, final String signature, final String superName, final String[] interfaces) {
            if (memberName == null) {
                found = true;
                result = signature;
            }
        }

        @Override
        public MethodVisitor visitMethod(final int access, final String name, final String descriptor, final String signature, final String[] exceptions) {
            if (name.equals(memberName) && descriptor.equals(memberDescriptor)) {
                found = true;
                result = signature;
            }
            return null;
        }
    }

    /** Collects type variables from the bounds of one type parameter, or from the method parameter. */
    private static final class Variables extends SignatureVisitor {
        private static final SignatureVisitor IGNORED = new SignatureVisitor(Opcodes.ASM9) {
        };

        private final String target;
        private final Set<String> direct = new LinkedHashSet<>();
        private final Set<String> nested = new LinkedHashSet<>();
        private String current;
        private int bounds;

        Variables(final String target) {
            super(Opcodes.ASM9);
            this.target = target;
        }

        VariableUse result() {
            // List<T> routes by List whatever T is. In Number & Comparable<T>, however, losing T also hides Comparable
            // because reifying the bound list fails on scope lookup for T.
            return new VariableUse(direct, bounds > 1 ? nested : Set.of());
        }

        @Override
        public void visitFormalTypeParameter(final String name) {
            current = name;
        }

        @Override
        public SignatureVisitor visitClassBound() {
            return bound();
        }

        @Override
        public SignatureVisitor visitInterfaceBound() {
            return bound();
        }

        private SignatureVisitor bound() {
            if (!current.equals(target)) {
                return IGNORED;
            }
            bounds++;
            return new TypeUse(direct, nested);
        }

        @Override
        public SignatureVisitor visitParameterType() {
            return target == null ? new TypeUse(direct, nested) : IGNORED;
        }

        // Return types, exceptions and supertypes never affect the parameter.
        @Override
        public SignatureVisitor visitReturnType() {
            return IGNORED;
        }

        @Override
        public SignatureVisitor visitExceptionType() {
            return IGNORED;
        }

        @Override
        public SignatureVisitor visitSuperclass() {
            return IGNORED;
        }

        @Override
        public SignatureVisitor visitInterface() {
            return IGNORED;
        }
    }

    /** Separates a type that is itself a variable, or an array of one, from variables used as type arguments. */
    private static final class TypeUse extends SignatureVisitor {
        private final Set<String> direct;
        private final Set<String> nested;

        TypeUse(final Set<String> direct, final Set<String> nested) {
            super(Opcodes.ASM9);
            this.direct = direct;
            this.nested = nested;
        }

        @Override
        public void visitTypeVariable(final String name) {
            direct.add(name);
        }

        @Override
        public SignatureVisitor visitTypeArgument(final char wildcard) {
            return new TypeUse(nested, nested);
        }
    }
}
