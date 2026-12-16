package io.github.aaf091.metadata;

/** One logged change: a full new value for an object, or its removal. */
sealed interface Mutation {
    record Put(ObjectMetadata metadata) implements Mutation {}

    record Delete(ObjectId id) implements Mutation {}
}
