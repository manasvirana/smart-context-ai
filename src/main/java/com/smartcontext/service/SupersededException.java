package com.smartcontext.service;

class SupersededException extends IllegalStateException {

    SupersededException() {
        super("a newer attempt owns this document");
    }
}
