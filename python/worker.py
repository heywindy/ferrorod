code = r'''
import io, json, os, socket, struct, sys

def launch():
    # The worker outlives this process, which only says that it is there.
    import secrets, subprocess
    word = secrets.token_hex(16)
    p = subprocess.Popen([sys.executable] + sys.orig_argv[-3:] + ['worker'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
    p.stdin.write(word.encode()); p.stdin.close()
    said = p.stdout.readline().decode().strip()
    if said != 'ready':
        print(said or 'the worker did not start'); sys.exit(0)
    print('ready ' + word)

class Missing(Exception): pass

class Refused(Exception):
    # What Spark itself says to a result.
    def __init__(self, name, text): super().__init__(name + chr(10) + text)

def java_double(v):
    if v != v: return 'NaN'
    if v in (float('inf'), float('-inf')): return 'Infinity' if v > 0 else '-Infinity'
    if v == 0 or 1e-3 <= abs(v) < 1e7: return repr(v) if 'e' not in repr(v) else format(v, 'f')
    digits, power = format_digits(v)
    return ('-' if v < 0 else '') + digits[0] + '.' + (digits[1:] or '0') + 'E' + str(power)

def format_digits(v):
    import decimal
    sign, digits, exponent = decimal.Decimal(repr(abs(v))).normalize().as_tuple()
    return ''.join(map(str, digits)), exponent + len(digits) - 1

def java_items(d):
    # In the order of a HashMap, which is what a dict becomes on the other side.
    if len(d) < 2: return list(d.items())
    def code(k):
        if isinstance(k, bool): return 1231 if k else 1237
        if isinstance(k, int): return k & 0xffffffff if -2**31 <= k < 2**31 else (k ^ (k >> 32)) & 0xffffffff if -2**63 <= k < 2**63 else missing(k)
        if isinstance(k, str):
            h, b = 0, k.encode('utf-16-be')
            for i in range(0, len(b), 2): h = (31 * h + b[i] * 256 + b[i + 1]) & 0xffffffff
            return h
        if k is None: return 0
        return missing(k)
    size = 16
    while len(d) > size * 3 // 4: size *= 2
    places = {}
    for k, v in d.items():
        h = code(k)
        places.setdefault((h ^ (h >> 16)) & (size - 1), []).append((k, v))
    if size >= 64 and max(map(len, places.values())) > 7: raise Missing('a dict of this form from a Python function')
    return [kv for i in sorted(places) for kv in places[i]]

def java_text(v):
    # What toString() makes of the value on the other side.
    import decimal
    if v is None: return 'null'
    if v is True: return 'true'
    if v is False: return 'false'
    if isinstance(v, (int, str)): return str(v)
    if isinstance(v, decimal.Decimal): return format(v, 'f') if -6 <= v.adjusted() and v.as_tuple().exponent <= 0 else missing(v)
    if isinstance(v, float): return java_double(v)
    if type(v) is list: return '[' + ', '.join(map(java_text, v)) + ']'
    if type(v) is dict: return '{' + ', '.join(java_text(k) + '=' + java_text(x) for k, x in java_items(v)) + '}'
    return missing(v)

def missing(v): raise Missing('a ' + type(v).__name__ + ' as the STRING that a Python function returns')

def as_type(v, t):
    # Spark takes what fits the type and makes NULL of everything else, without a word.
    import decimal
    from pyspark.sql import types as T
    if v is None: return None
    whole = isinstance(v, int) and not isinstance(v, bool)
    if isinstance(t, T.StringType): return java_text(v)
    if isinstance(t, T.BooleanType): return v if isinstance(v, bool) else None
    bits = {'tinyint': 8, 'smallint': 16, 'int': 32, 'bigint': 64}.get(t.simpleString())
    if bits:
        if not whole or not -2**63 <= v < 2**63: return None
        return (v + 2**(bits - 1)) % 2**bits - 2**(bits - 1)
    if isinstance(t, (T.FloatType, T.DoubleType)): return float(v) if isinstance(v, float) else None
    if isinstance(t, (T.DateType, T.TimestampType, T.TimestampNTZType)): return v if whole else None
    if isinstance(t, T.DecimalType):
        if not isinstance(v, decimal.Decimal): return None
        if not v.is_finite(): missing(v)
        with decimal.localcontext() as c:
            c.prec = 100
            x = v.quantize(decimal.Decimal(1).scaleb(-t.scale), rounding=decimal.ROUND_HALF_UP)
        if len(x.as_tuple().digits) <= t.precision or x == 0: return x
        raise Refused('NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION', ' The ' + format(x, 'f') + ' rounded half up from ' + format(v, 'f') + ' cannot be represented as Decimal(' + str(t.precision) + ', ' + str(t.scale) + ').')
    if isinstance(t, T.BinaryType): return v.encode() if isinstance(v, str) else bytes(v) if isinstance(v, (bytes, bytearray)) else None
    if isinstance(t, T.ArrayType): return [as_type(x, t.elementType) for x in v] if isinstance(v, (list, tuple)) else None
    if isinstance(t, T.MapType): return [(as_type(k, t.keyType), as_type(x, t.valueType)) for k, x in java_items(v)] if isinstance(v, dict) else None
    if isinstance(t, T.StructType):
        if not isinstance(v, tuple): return None
        if len(v) != len(t.fields): raise Refused('STRUCT_ARRAY_LENGTH_MISMATCH', 'Input row does not have expected number of values required by the schema. ' + str(len(t.fields)) + ' fields are required while ' + str(len(v)) + ' values are provided.')
        return {f.name: as_type(x, f.dataType) for f, x in zip(t.fields, v)}
    missing(v)

def column_of(values, t):
    import pyarrow as pa
    from pyspark.sql import types as T
    # Most functions return just what they said, and then there is nothing to convert.
    plain = {T.LongType: int, T.StringType: str, T.DoubleType: float, T.BooleanType: bool}.get(type(t))
    if plain and set(map(type, values)) <= {plain, type(None)}:
        try: return pa.array(values, type=arrow_type(t), from_pandas=False)
        except (OverflowError, pa.ArrowInvalid): pass
    return pa.array([as_type(v, t) for v in values], type=arrow_type(t))

def arrow_type(t):
    import pyarrow as pa
    from pyspark.sql import types as T
    if isinstance(t, T.TimestampType): return pa.timestamp('us', tz='UTC')
    if isinstance(t, T.ArrayType): return pa.list_(pa.field('element', arrow_type(t.elementType)))
    if isinstance(t, T.MapType): return pa.map_(arrow_type(t.keyType), arrow_type(t.valueType))
    if isinstance(t, T.StructType): return pa.struct([pa.field(f.name, arrow_type(f.dataType)) for f in t.fields])
    from pyspark.sql.pandas.types import to_arrow_type
    return to_arrow_type(t)

def rows_of(table):
    import pyarrow as pa
    try: from pyspark.sql.conversion import ArrowTableToRowsConversion
    except ImportError: from pyspark.sql.connect.conversion import ArrowTableToRowsConversion
    from pyspark.sql.pandas.types import from_arrow_schema
    if table.num_columns == 0: return [()] * table.num_rows
    simple = lambda t: pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_string(t) or pa.types.is_boolean(t)
    if all(simple(f.type) for f in table.schema): return list(zip(*(c.to_pylist() for c in table.columns)))
    def plain(v):
        if isinstance(v, bytes): return bytearray(v)
        return v
    return [tuple(plain(x) for x in r) for r in ArrowTableToRowsConversion.convert(table, from_arrow_schema(table.schema))]

def stream_of(table, cuts=None):
    import pyarrow as pa
    out = io.BytesIO()
    with pa.ipc.new_stream(out, table.schema) as w:
        if cuts is None: w.write_table(table, max_chunksize=10000)
        else:
            at = 0
            for n in cuts:
                w.write_table(table.slice(at, n).combine_chunks())
                at += n
    return out.getvalue()

def as_struct(table):
    import pyarrow as pa
    arrays = [c.combine_chunks() if c.num_chunks != 1 else c.chunk(0) for c in table.columns]
    return pa.table([pa.StructArray.from_arrays(arrays, fields=list(table.schema))], names=['_0'])

class Failed(Exception): pass

def run(ask, command, data):
    mine = '%d.%d' % sys.version_info[:2]
    if ask['python'] != mine: raise Missing('a function of Python ' + ask['python'] + ' in Python ' + mine + ' (FERROROD_PYTHON names another one)')
    import pickle
    import pyarrow as pa
    from pyspark import worker
    from pyspark.serializers import CPickleSerializer
    kind = ask['eval']
    table = pa.ipc.open_stream(data).read_all()
    if kind in (200, 204, 205, 207) and ask['cuts'] is None:
        # Where the partitions are is open. If it matters for the result, nobody can foresee it.
        half = table.num_rows // 2
        one = run(dict(ask, cuts=[table.num_rows]), command, data)
        two = run(dict(ask, cuts=[half, table.num_rows - half]), command, data) if half else one
        read = lambda b: pa.ipc.open_stream(b).read_all()
        if one != two and not read(one).combine_chunks().equals(read(two).combine_chunks()): raise Missing('a Python function that depends on which rows it gets together')
        return one
    if kind in (205, 207) and 'part' not in ask:
        # Every partition has a run of its own.
        at, outs = 0, []
        whole = as_struct(table)
        for n in ask['cuts']:
            t = run(dict(ask, part=whole.slice(at, n)), command, data)
            if t.num_columns: outs.append(t)
            at += n
        return stream_of(pa.concat_tables(outs) if outs else pa.table({}))
    if 'part' in ask: table = ask['part']
    head = io.BytesIO()
    number = lambda n: head.write(struct.pack('!i', n))
    def text(b): number(len(b)); head.write(b)
    flag = lambda b: head.write(struct.pack('!?', b))
    number(0); text(ask['python'].encode()); flag(False); number(0); text(b'')
    for _ in range(3): number(0)
    head.write(struct.pack('!q', 0)); number(1); number(0); number(0)
    text(b''); number(0); flag(False); number(0)
    number(kind)
    if kind != 100:
        conf = {'spark.sql.session.timeZone': ask['zone'], 'spark.sql.execution.arrow.maxRecordsPerBatch': '10000', 'spark.sql.execution.pandas.convertToArrowArraySafely': 'false', 'spark.sql.legacy.execution.pandas.groupedMap.assignColumnsByName': 'true'}
        number(len(conf))
        for k, v in conf.items(): text(k.encode()); text(v.encode())
    flag(False)
    number(1)
    places = ask['places']
    number(len(places))
    for i in places:
        number(i)
        if kind in (100, 101, 200, 202, 204, 203): flag(False)
    number(1); text(command)
    if kind == 100:
        rows = rows_of(table)
        for i in range(0, len(rows), 100): text(pickle.dumps(rows[i:i + 100], 4))
        number(-1)
    else:
        cuts = ask['cuts'] if 'part' not in ask else None
        if kind in (200, 204): cuts = [min(10000, n - i) for n in cuts for i in range(0, n, 10000)]
        head.write(stream_of(table, cuts if kind != 101 else None))
    number(-4)
    head.seek(0)
    out = io.BytesIO()
    try: worker.main(head, out)
    except SystemExit: pass
    back = io.BytesIO(out.getvalue())
    take = lambda: struct.unpack('!i', back.read(4))[0]
    if kind == 100:
        _, t = CPickleSerializer().loads(command)
        values = []
        while True:
            n = take()
            if n == -2: raise Failed(back.read(take()).decode())
            if n < 0: break
            values.extend(pickle.loads(back.read(n)))
        done = column_of(values, t)
        return stream_of(pa.table([done], names=['r']))
    n = take()
    if n == -2: raise Failed(back.read(take()).decode())
    if n in (-1, -3) and kind in (201, 205, 207): return pa.table({}) if 'part' in ask else stream_of(pa.table({}))
    if n != -6: raise Missing('what a Python function returned')
    done = pa.ipc.open_stream(back).read_all()
    # What went wrong after the first rows stands behind them.
    if back.read(4) == struct.pack('!i', -2): raise Failed(back.read(take()).decode())
    if kind in (201, 205, 207):
        done = pa.Table.from_batches([pa.RecordBatch.from_struct_array(b.column(0)) for b in done.to_batches()], schema=pa.schema(list(done.schema.field(0).type)))
        if 'part' in ask: return done
    return stream_of(done)

def work():
    word = sys.stdin.buffer.read()
    try:
        import pandas, pyarrow
        from pyspark import worker
    except Exception as e:
        print('a Python with pyspark, pandas and pyarrow is needed: ' + str(e).splitlines()[0]); return
    s = socket.create_connection(('127.0.0.1', int(sys.argv[1])))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.sendall(word)
    print('ready', flush=True)
    os.environ['SPARK_SIMPLIFIED_TRACEBACK'] = '1'
    null = os.open(os.devnull, os.O_WRONLY)
    os.dup2(null, 1)
    f = s.makefile('rb')
    def block():
        n = f.read(8)
        if len(n) < 8: sys.exit(0)
        return f.read(struct.unpack('<q', n)[0])
    while True:
        ask, command, data = json.loads(block()), block(), block()
        try: mark, out = b'r', run(ask, command, data)
        except Failed as e:
            # How long the pieces are is up to Spark, and so is whether this fails.
            mark, out = (b'm' if 'was not the required length' in str(e) else b'f'), str(e).encode()
        except Refused as e: mark, out = b'e', str(e).encode()
        except Missing as e: mark, out = b'm', str(e).encode()
        except Exception as e:
            import traceback
            mark, out = b'm', ('a Python function: ' + traceback.format_exc()).encode()
        s.sendall(struct.pack('<q', len(out) + 1) + mark + out)

if sys.argv[-1] == 'worker': work()
else: launch()
'''
assert '"' not in code and '\\' not in code and '$' not in code
open('src/connect/worker.blood','w').write('''/// The program that runs the functions of the user. It is Python, and the only thing here that is no Blood: the functions are Python too.
///
/// It gives them to the same code of PySpark that Spark itself starts, so arguments and results have the forms they have there.
namespace ferrorod

const WORKER: str = "'''+code.strip('\n')+'''
"
''')
