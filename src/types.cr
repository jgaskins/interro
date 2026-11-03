require "uuid"

module Interro
  alias Value = Union(
    Nil,
    Bool,
    String,
    Bytes,
    Int8, Int16, Int32, Int64,
    Float32, Float64,
    Time,
    Time::Span,
    UUID,
    Array(Any),
  )

  record Any, value : Value do
    def self.new(values : Array)
      new args(values)
    end

    def self.new(any : self)
      any
    end

    def initialize(@value : Array(self))
    end

    def to_s(io)
      value.to_s io
    end

    def inspect(io)
      value.inspect io
    end

    protected def self.args(args : Array(self))
      args
    end

    protected def self.args(args : Array)
      args.map { |value| new(value) }
    end
  end
end

module PQ
  struct Param
    def self.encode(any : Interro::Any)
      encode any.value
    end

    def self.encode_array(io, any : Interro::Any)
      encode_array io, any.value
    end
  end
end
