package org.squerall

/** A problem with the user's input (query, mappings or config), reported without a stack trace */
class SquerallException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)
