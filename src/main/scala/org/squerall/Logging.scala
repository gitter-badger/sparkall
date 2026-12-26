package org.squerall

import com.typesafe.scalalogging.Logger

trait Logging {
  protected val logger: Logger = Logger("Squerall")
}
