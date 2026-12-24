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
     * @return {@code true} if the parameter depends on such a declaration, or if a class file needed to decide is unavailable
     */
    static boolean isLostBy(final Method handler) {
        try {
            for (final String name : variablesOf(handler, null)) {
                if (isLost(name, handler, new HashSet<>())) {
                    return true;
                }
            }
            return false;
        } catch (final IOException | RuntimeException | LinkageError e) {
            return true; // Guessing here can deliver events that the lost bound excludes.
        }
    }

    /** Finds the declaration of {@code name} from the inside out, as reflection does, and follows its bounds. */
    private static boolean isLost(final String name, final GenericDeclaration start, final Set<TypeVariable<?>> visited) throws IOException {
        for (GenericDeclaration scope = start; scope != null;) {
            for (final TypeVariable<?> variable : scope.getTypeParameters()) {
                if (variable.getName().equals(name)) {
                    if (visited.add(variable)) { // <T extends Comparable<T>> mentions itself.
                        for (final String bound : variablesOf(scope, name)) {
                            if (isLost(bound, scope, visited)) {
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

    /**
     * Returns the type variables that determine the erasure or the additional bounds of a type.
     *
     * @param declaration the declaration whose generic signature is read
     * @param variable the type parameter whose bounds are inspected, or {@code null} for the parameter of a handler
     */
    private static Set<String> variablesOf(final GenericDeclaration declaration, final String variable) throws IOException {
        final Class<?> owner = declaration instanceof Executable executable ? executable.getDeclaringClass() : (Class<?>) declaration;
        final String signature = genericSignature(owner, declaration);
        if (signature == null) {
            return Set.of(); // Nothing generic was declared.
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
            return finder.result;
        }
    }

    /** Finds the generic signature of a class, or of one of its methods or constructors. */
    private static final class SignatureFinder extends ClassVisitor {
        private final String memberName;
        private final String memberDescriptor;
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
                result = signature;
            }
        }

        @Override
        public MethodVisitor visitMethod(final int access, final String name, final String descriptor, final String signature, final String[] exceptions) {
            if (name.equals(memberName) && descriptor.equals(memberDescriptor)) {
                result = signature;
            }
            return null;
        }
    }

    /** Collects type variables from the bounds of one type parameter, or from the method parameter. */
    private static final class Variables extends SignatureVisitor {
        private final String target;
        private final Set<String> direct = new LinkedHashSet<>();
        private final Set<String> nested = new LinkedHashSet<>();
        private String current;
        private int bounds;

        Variables(final String target) {
            super(Opcodes.ASM9);
            this.target = target;
        }

        Set<String> result() {
            // List<T> routes by List whatever T is. In Number & Comparable<T>, however, losing T also hides Comparable.
            if (bounds > 1) {
                direct.addAll(nested);
            }
            return direct;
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

        private static SignatureVisitor ignored() {
            return new TypeUse(new HashSet<>(), new HashSet<>());
        }

        private SignatureVisitor bound() {
            if (!current.equals(target)) {
                return ignored();
            }
            bounds++;
            return new TypeUse(direct, nested);
        }

        @Override
        public SignatureVisitor visitParameterType() {
            return target == null ? new TypeUse(direct, nested) : ignored();
        }

        /** Return types, exceptions and supertypes never affect the parameter. */
        @Override
        public SignatureVisitor visitReturnType() {
            return ignored();
        }

        @Override
        public SignatureVisitor visitExceptionType() {
            return ignored();
        }

        @Override
        public SignatureVisitor visitSuperclass() {
            return ignored();
        }

        @Override
        public SignatureVisitor visitInterface() {
            return ignored();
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
