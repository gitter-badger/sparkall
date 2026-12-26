package org.squerall

import scala.io.Source

object Files {
  def read(path: String): String = {
    val source = Source.fromFile(path)
    try source.mkString finally source.close()
  }
}
