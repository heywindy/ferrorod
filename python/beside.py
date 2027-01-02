code = r'''
# Python reads this file when it starts. `ferrorod run` puts it there, so that a session of PySpark with a master is one of ferrorod.
import functools, importlib.util, os, sys, threading, time, weakref

HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAM = os.environ.get('FERROROD_PROGRAM')
# For each client, the numbers of the DataFrames that are gone and that it has not told yet.
GONE = weakref.WeakKeyDictionary()

TIES = os.environ.get('FERROROD_TIES', '')

def of_program(name):
    library = os.path.dirname(os.__file__) + os.sep
    return not name.startswith((HERE, library, '<')) and os.sep + 'site-packages' + os.sep not in name and os.sep + 'dist-packages' + os.sep not in name

def line_of_program():
    # The nearest line of the program itself, and the test that runs.
    f = sys._getframe(2)
    while f and not of_program(f.f_code.co_filename): f = f.f_back
    return '%s:%d' % (os.path.relpath(f.f_code.co_filename), f.f_lineno) if f else '', os.environ.get('PYTEST_CURRENT_TEST', '').rsplit(' (', 1)[0]

def asked_at():
    # For the report of open orders.
    line, test = line_of_program()
    return (' ferrorod-at:' + line if line else '') + (' ferrorod-test:' + test if test else '')

def mark(what):
    # For `ferrorod run`, which says at the end when nobody came: Python read this file, and a session was made.
    try: open(os.path.join(HERE, what), 'w').close()
    except OSError: pass

def others():
    # Somebody else may have a file with this name too.
    kept = sys.path[:]
    mine = sys.modules.pop('sitecustomize', None)
    sys.path[:] = [p for p in sys.path if os.path.abspath(p or '.') != HERE]
    try: importlib.import_module('sitecustomize')
    except ImportError as e:
        if e.name != 'sitecustomize': raise
        if mine: sys.modules['sitecustomize'] = mine
    finally: sys.path[:] = kept

def cores_of(options):
    # How many parts rows have, on which rand(), sample() and the numbers of rows depend, comes from the master.
    import re
    given = str(options.get('spark.default.parallelism', ''))
    if given.isdigit() and int(given) > 0: return given
    master = options.get('spark.master', os.environ.get('MASTER', 'local[*]'))
    if master == 'local': return '1'
    m = re.fullmatch('local.([0-9]+)(,[ ]*[0-9]+)?]', master)
    return m.group(1) if m else None

class Server:
    # One for this process, and it ends with it: it waits for the end of its input.
    process = owner = None
    # One question at a time goes through the pipes to it. `whole`: nobody left one in the middle.
    turn, whole = threading.Lock(), True

    @classmethod
    def url(cls, options):
        import subprocess
        if cls.process is not None and cls.owner == os.getpid(): cls.alive()
        if cls.process is None or cls.owner != os.getpid():
            mark('came')
            env = {k: v for k, v in os.environ.items() if k not in ('SPARK_REMOTE', 'SPARK_CONNECT_MODE_ENABLED')}
            env['PYTHONPATH'] = os.pathsep.join(p for p in env.get('PYTHONPATH', '').split(os.pathsep) if p and p != HERE)
            env.setdefault('PYSPARK_PYTHON', sys.executable)
            if TIES: env['FERROROD_TIES'] = TIES.replace('%p', str(os.getpid()))
            cores = cores_of(options)
            if cores: env['FERROROD_CORES'] = cores
            # Without `close_fds`, Python starts it without a fork. A program that has gRPC does not always survive one on a Mac.
            cls.process = subprocess.Popen([PROGRAM, 'beside'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, close_fds=False)
            cls.owner, cls.whole = os.getpid(), True
            cls.port = cls.process.stdout.readline().decode().strip()
            if not cls.port.isdigit(): raise RuntimeError('ferrorod did not start')
        return 'sc://localhost:' + cls.port

    @classmethod
    def ask(cls, call, question):
        # The answer without gRPC, which takes longer than many an answer itself: its messages, and what is wrong. None when it has
        # to be asked there, because another thread is asking here or somebody left a question in the middle.
        if cls.process is None or cls.owner != os.getpid() or not cls.whole or not cls.turn.acquire(blocking=False): return None
        try:
            cls.whole = False
            to, back = cls.process.stdin, cls.process.stdout
            to.write((len(question) + 1).to_bytes(4, 'little') + bytes([call]) + question)
            to.flush()
            size = back.read(8)
            whole = back.read(int.from_bytes(size, 'little'))
            if len(size) < 8 or len(whole) != int.from_bytes(size, 'little'): raise cls.gone()
            cls.whole = True
            parts, at = [], 1
            while at < len(whole):
                end = at + 4 + int.from_bytes(whole[at:at + 4], 'little')
                parts.append(whole[at + 4:end])
                at = end
            return whole[0], parts
        except (OSError, ValueError): raise cls.gone()
        finally: cls.turn.release()

    @classmethod
    def alive(cls, wait=0):
        # What the sessions knew is gone with it, so that a new one in its place would answer wrongly.
        import subprocess
        try: cls.process.wait(wait)
        except subprocess.TimeoutExpired: return
        raise cls.gone()

    @classmethod
    def gone(cls):
        import subprocess
        try: code = cls.process.wait(5)
        except subprocess.TimeoutExpired: code = 'none'
        if code in (-1, -2, -9, -15):
            return RuntimeError('ferrorod was ended from outside by signal %d while it worked%s. Everything that this session held is gone.' % (-code, ', perhaps by the system because the memory ran out: FERROROD_MEMORY sets how many gigabytes it may take' if code == -9 else ''))
        return RuntimeError('ferrorod ended while it worked (exit code %s). This is a mistake in ferrorod: the last thing it wrote says where.' % code)

    @classmethod
    def close(cls):
        if cls.process is None or cls.owner != os.getpid(): return
        import subprocess
        server, cls.process = cls.process, None
        # The end of its input ends it. A process that was forked from this one holds that input too, so it is also told, unless another
        # thread is asking.
        if cls.turn.acquire(blocking=False):
            try:
                if cls.whole: server.stdin.write(bytes([1, 0, 0, 0, 255]))
            except (OSError, ValueError): pass
            finally: cls.turn.release()
        try: server.stdin.close()
        except OSError: pass
        try: server.wait(5)
        except subprocess.TimeoutExpired: server.kill(); server.wait()
        server.stdout.close()

class Rows:
    # What programs do with an RDD on the way to a DataFrame, in this process. What depends on the parts of an RDD, or gives the rows
    # in an order that only Spark knows, is not here.
    kept = set()
    _full = False
    # Set while a step runs for which Spark would not read all rows, or would read them twice.
    part = False
    def _some(self):
        before, Rows.part = Rows.part, True
        try: return self._get()
        finally: Rows.part = before
    def __init__(self, get): self._get = get
    def _then(self, step, f):
        # Spark sends a copy of the function away, and what that one changes stays there.
        from pyspark import cloudpickle
        sent = cloudpickle.dumps(f)
        return Rows(lambda: step(cloudpickle.loads(sent), self._get()))
    def map(self, f, preservesPartitioning=False): return self._then(lambda g, rows: [g(x) for x in rows], f)
    def filter(self, f): return self._then(lambda g, rows: [x for x in rows if g(x)], f)
    def flatMap(self, f, preservesPartitioning=False): return self._then(lambda g, rows: [y for x in rows for y in g(x)], f)
    def mapValues(self, f): return self._then(lambda g, rows: [(k, g(v)) for k, v in rows], f)
    def flatMapValues(self, f): return self._then(lambda g, rows: [(k, y) for k, v in rows for y in g(v)], f)
    def keyBy(self, f): return self._then(lambda g, rows: [(g(x), x) for x in rows], f)
    def sortBy(self, keyfunc, ascending=True, numPartitions=None): return Rows(self._some)._then(lambda g, rows: sorted(rows, key=g, reverse=not ascending), keyfunc)
    def zipWithIndex(self): return Rows(lambda: [(x, i) for i, x in enumerate(self._some())])
    def keys(self): return Rows(lambda: [x[0] for x in self._get()])
    def values(self): return Rows(lambda: [x[1] for x in self._get()])
    def union(self, other): return Rows(lambda: self._get() + other._get())
    def cache(self):
        if self in Rows.kept: return self
        get, kept, me = self._get, [], weakref.ref(self)
        def once():
            if not kept: kept.append(get())
            if me() is not None: me()._full = me() in Rows.kept
            return list(kept[0])
        self._get = once
        Rows.kept.add(self)
        return self
    def persist(self, storageLevel=None): return self.cache()
    def unpersist(self, blocking=False):
        Rows.kept.discard(self)
        self._full = False
        return self
    def collect(self): return self._get()
    def collectAsMap(self): return dict(self._get())
    def toLocalIterator(self, prefetchPartitions=False): return iter(self._get())
    def foreach(self, f): self.map(f)._get()
    def first(self):
        rows = self._some()
        if not rows: raise ValueError('RDD is empty')
        return rows[0]
    def reduce(self, f):
        import functools
        rows = self._get()
        if not rows: raise ValueError('Can not reduce() empty RDD')
        return functools.reduce(f, rows)
    def sum(self): return sum(self._get())
    def max(self, key=None): return self.reduce(max if key is None else lambda a, b: max(a, b, key=key))
    def min(self, key=None): return self.reduce(min if key is None else lambda a, b: min(a, b, key=key))
    def toDF(self, schema=None, sampleRatio=None):
        from pyspark.sql import SparkSession
        return SparkSession.active().createDataFrame(self, schema, sampleRatio)
    def count(self): return len(self._get())
    def isEmpty(self): return not self._some()
    def take(self, num): return self._some()[:num]
    def __getattr__(self, name):
        from pyspark.errors import PySparkAttributeError
        raise PySparkAttributeError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: ' + name + ' of an RDD, because there is no JVM')

def types_of(session, rows, names, ratio):
    # The types that Spark finds for the rows of an RDD. Without a ratio the first row says them, and more are read only while one is unknown.
    from pyspark.errors import PySparkValueError
    from pyspark.sql.types import _has_nulltype, _infer_schema, _merge_type
    if not rows: raise ValueError('RDD is empty')
    if hasattr(rows[0], '__len__') and len(rows[0]) == 0: raise PySparkValueError(errorClass='CANNOT_INFER_EMPTY_SCHEMA', messageParameters={})
    about = 'spark.sql.pyspark.'
    said = lambda name: str(session.conf.get(about + name)).lower() == 'true'
    how = {'infer_dict_as_struct': said('inferNestedDictAsStruct.enabled'),
           'prefer_timestamp_ntz': session.conf.get('spark.sql.timestampType') == 'TIMESTAMP_NTZ'}
    whole = dict(how, infer_array_from_first_element=said('legacy.inferArrayTypeFromFirstElement.enabled'),
                 infer_map_from_first_pair=said('legacy.inferMapTypeFromFirstPair.enabled'))
    if ratio is not None:
        found = _infer_schema(rows[0], names, **whole)
        for x in rows[1:]: found = _merge_type(found, _infer_schema(x, names, **whole))
        return found
    found = _infer_schema(rows[0], names, **how)
    for x in rows[1:100]:
        if not _has_nulltype(found): break
        found = _merge_type(found, _infer_schema(x, names, **whole))
    if _has_nulltype(found): raise PySparkValueError(errorClass='CANNOT_DETERMINE_TYPE', messageParameters={})
    return found

def fitting(rows, kind):
    # Nobody checks these rows, and Spark reads a value of another type as NULL.
    from pyspark.errors import PySparkValueError
    from pyspark.sql.types import ArrayType, MapType, StructType, _make_type_verifier
    checks = [_make_type_verifier(f.dataType) for f in kind.fields]
    def fit(x, f, check):
        try: check(x)
        except (TypeError, ValueError):
            if isinstance(f.dataType, (ArrayType, MapType, StructType)):
                raise PySparkValueError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: rows of an RDD with values of another type inside of the column ' + f.name)
            return None
        return x
    out = []
    for r in rows:
        if len(r) != len(checks): raise PySparkValueError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: rows of an RDD with different numbers of values')
        out.append(tuple(fit(x, f, c) for x, f, c in zip(r, kind.fields, checks)))
    return out

def frame_of(session, before, rows, schema, ratio, verify):
    # A DataFrame from an RDD, with the types and the checks of Spark and not those of its client.
    from pyspark.sql.types import DataType, StructType, _create_converter, _make_type_verifier
    rows = rows.collect()
    if isinstance(schema, str): schema = session.client._analyze(method='ddl_parse', ddl_string=schema).parsed
    if schema is None or isinstance(schema, (list, tuple)):
        kind = types_of(session, rows, schema, ratio)
        turn = _create_converter(kind)
        rows = [turn(x) for x in rows]
        if schema is not None:
            for i, name in enumerate(schema): kind.fields[i].name = kind.names[i] = name
        return before(session, fitting([(x,) if len(kind.fields) == 1 and not isinstance(x, (tuple, list)) else x for x in rows], kind), kind)
    if isinstance(schema, DataType):
        if not isinstance(schema, StructType):
            rows, schema = [(x,) for x in rows], StructType().add('value', schema)
        if verify is None or verify:
            check = _make_type_verifier(schema)
            for x in rows: check(x)
        elif rows and all(isinstance(x, (tuple, list)) for x in rows): rows = fitting(rows, schema)
    return before(session, rows, schema)

def lines_of(rows):
    # A file with a text of JSON in each line. In a text of several lines they are only space, unless they stand inside of quotes.
    import json, tempfile
    out = []
    for x in rows:
        x = str(x)
        if chr(10) in x or chr(13) in x:
            try: json.loads(x)
            except ValueError: raise ValueError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: a text of several lines that is no JSON in spark.read.json of an RDD')
            x = x.replace(chr(10), ' ').replace(chr(13), ' ')
        out.append(x + chr(10))
    with tempfile.NamedTemporaryFile('w', suffix='.json', dir=HERE, delete=False, encoding='utf-8', newline='') as f: f.write(''.join(out))
    return f.name

def readwriter_module(m):
    before = m.DataFrameReader.json
    def json(self, path, *a, **k):
        if not isinstance(path, Rows): return before(self, path, *a, **k)
        # These are about files, and Spark does not look at them here.
        about = ('multiline', 'pathglobfilter', 'recursivefilelookup', 'modifiedbefore', 'modifiedafter')
        self._options = {n: v for n, v in self._options.items() if n.lower() not in about}
        return before(self, lines_of(path.collect()), *a, **{n: v for n, v in k.items() if n.lower() not in about})
    m.DataFrameReader.json = json
    put = m.DataFrameWriter.mode
    def mode(self, saveMode):
        # Classic Spark knows more words than its client and says at once which one is wrong.
        if not isinstance(saveMode, str): return put(self, saveMode)
        word = saveMode.lower()
        if word in ('errorifexists', 'default'): return put(self, 'error')
        if word in ('append', 'overwrite', 'ignore', 'error'): return put(self, saveMode)
        from pyspark.errors.exceptions.connect import AnalysisException
        q = lambda text: chr(34) + text + chr(34)
        known = ', '.join(q(w) for w in ('append', 'overwrite', 'ignore', 'error', 'errorifexists')) + ', and ' + q('default')
        raise AnalysisException(f'[INVALID_SAVE_MODE] The specified save mode {q(saveMode)} is invalid. Valid save modes include {known}. SQLSTATE: 42000', 'INVALID_SAVE_MODE', {'mode': q(saveMode)}, sql_state='42000')
    m.DataFrameWriter.mode = mode

def counter(session, value, param):
    # An accumulator as PySpark has it. What functions of a DataFrame added to it is with the server, which also says when Spark would have
    # another sum than it can know: see src/connect/counted.blood.
    from pyspark import accumulators as A
    if param is None:
        param = {int: A.INT_ACCUMULATOR_PARAM, float: A.FLOAT_ACCUMULATOR_PARAM, complex: A.COMPLEX_ACCUMULATOR_PARAM}.get(type(value))
        if param is None:
            if isinstance(value, (int, float, complex)): param = A.INT_ACCUMULATOR_PARAM if isinstance(value, int) else A.FLOAT_ACCUMULATOR_PARAM if isinstance(value, float) else A.COMPLEX_ACCUMULATOR_PARAM
            else: raise TypeError('No default accumulator param for type ' + str(type(value)))

    class Accumulator(A.Accumulator):
        _open = None
        def __reduce__(self):
            # The text says to the server which function has it.
            make, args = A.Accumulator.__reduce__(self)
            return make, args, {'_ferrorod': 'ferrorod accumulator ' + str(self.aid) + ';'}
        def _known(self):
            Sums.gather()
            if self._open:
                from pyspark.errors import PySparkRuntimeError
                raise PySparkRuntimeError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: the value of this accumulator, because ' + self._open + '. Give it a new value to count on')
            return self._value
        value = property(_known)
        @value.setter
        def value(self, v):
            Sums.gather()
            self._value, self._open = v, None
        def add(self, term):
            if Rows.part: self._open = 'not all rows of an RDD are asked for, and Spark stops somewhere'
            A.Accumulator.add(self, term)
        def __str__(self): return str(self._known())
        def __repr__(self): return 'Accumulator<id=' + str(self.aid) + ', value=' + str(self._known()) + '>'

    Accumulator.__qualname__ = 'Accumulator'
    Sums.sessions.add(session)
    Sums.last += 1
    return Accumulator(Sums.last - 1, value, param)

class Sums:
    last = 0
    sessions = weakref.WeakSet()
    @classmethod
    def gather(cls):
        import pickle
        from pyspark.accumulators import _accumulatorRegistry
        for session in list(cls.sessions):
            if session.is_stopped: continue
            for line in plan_told(session, 104, sql_plan(session, 'select 1')).splitlines():
                number, sign, rest = line.split(' ', 2)
                a = _accumulatorRegistry.get(int(number))
                if a is None: continue
                if sign == '?': a._open = a._open or rest
                else: a._value = a.accum_param.addInPlace(a._value, pickle.loads(bytes.fromhex(rest)))

class Context:
    # What tests ask of a SparkContext although they have no use for one.
    def __init__(self, session, options): self._session, self._options = session, options
    version = property(lambda self: self._session.version)
    _jvm = property(lambda self: Package(self._session))
    _jsc = property(lambda self: JavaContext(self._session))
    appName = property(lambda self: self._options.get('spark.app.name', 'pyspark-shell'))
    master = property(lambda self: self._options.get('spark.master', 'local[*]'))
    def setLogLevel(self, level): pass
    def setJobGroup(self, *a, **k): pass
    def setJobDescription(self, *a): pass
    def setLocalProperty(self, *a): pass
    def stop(self):
        if Sums.last: Sums.gather()
        self._session.stop()
    def parallelize(self, c, numSlices=None):
        from pyspark import cloudpickle
        kept = cloudpickle.dumps(list(c))
        return Rows(lambda: cloudpickle.loads(kept))
    def emptyRDD(self): return Rows(lambda: [])
    def accumulator(self, value, accum_param=None): return counter(self._session, value, accum_param)
    def __getattr__(self, name):
        from pyspark.errors import PySparkAttributeError
        raise PySparkAttributeError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: sparkContext.' + name + ', because there is no JVM')

def session_module(m):
    builder = m.SparkSession.Builder
    before = builder.getOrCreate
    builder._validate_startup_urls = lambda self: None
    def getOrCreate(self):
        if 'spark.remote' in self._options: return before(self)
        os.environ['SPARK_REMOTE'] = Server.url(self._options)
        mode = os.environ.get('SPARK_API_MODE', '')
        if mode.lower() == 'connect': self._options.setdefault('spark.api.mode', mode)
        options = dict(self._options)
        session = before(self)
        known = session.__dict__.setdefault('_ferrorod', {})
        known.update(options)
        near(session.client)
        # There a name can mean other columns from one question to the next, so nothing of it is worked out or remembered here.
        if options.get('spark.api.mode', '').lower() == 'connect': session.client._ferrorod_ask = True
        return session
    builder.getOrCreate = getOrCreate

# What programs reach of a JVM through `_jvm`, `_jsc`, `_jsparkSession` and `_jdf`. Each class stands for one of Java and has those of
# its members that are true here. Everything else is refused with the way that the program took.

class Java:
    _way = '_jvm'
    def __getattr__(self, name):
        from pyspark.errors import PySparkAttributeError
        raise PySparkAttributeError('ferrorod has no JVM, so there is no ' + self._way + '.' + name + '. Use what PySpark has for it, or a real Spark for this test.',
                                    errorClass='JVM_ATTRIBUTE_NOT_SUPPORTED', messageParameters={'attr_name': self._way + '.' + name})
    def __str__(self): return self.toString()

def java_error(kind, text):
    # What Java throws and PySpark has no class for. A program that still has Py4J may catch its error.
    try: from py4j.protocol import Py4JJavaError
    except ImportError: return RuntimeError(kind + ': ' + text)
    class Thrown(Py4JJavaError):
        def __init__(self): Exception.__init__(self, kind + ': ' + text)
        def __str__(self): return 'An error occurred while calling Java.' + chr(10) + ': ' + kind + ': ' + text
    return Thrown()

class Package(Java):
    # A part of a name in Java, until it is the name of something that there is.
    def __init__(self, session, way=''): self._session, self._own, self._way = session, way, '_jvm.' + way if way else '_jvm'
    def __getattr__(self, name):
        way = self._own + '.' + name if self._own else name
        if way in KNOWN: return KNOWN[way]
        if any(k.startswith(way + '.') for k in KNOWN): return Package(self._session, way)
        return Java.__getattr__(self, name)

def plan_told(session, mode, plan):
    # Spark has no such modes of EXPLAIN. The server knows them: see src/connect/explain.blood.
    client = session.client
    req = client._analyze_plan_request_with_metadata()
    req.explain.plan.CopyFrom(plan)
    req.explain.explain_mode = mode
    try: return client._stub.AnalyzePlan(req, metadata=client._builder.metadata()).explain.explain_string
    except Exception as e: client._handle_error(e)

def sql_plan(session, text):
    from pyspark.sql.connect.plan import SQL
    return SQL(text).to_proto(session.client)

class Plan(Java):
    # A plan as text: docs/support.md says what is true about it.
    def __init__(self, way, tell): self._way, self._tell = way, tell
    def toString(self): return self._tell()

class Parsed(Java):
    # Only that the text could be read. Nobody made a plan of it.
    _way = '_jsparkSession.sessionState().sqlParser().parsePlan()'

class Parser(Java):
    _way = '_jsparkSession.sessionState().sqlParser()'
    def __init__(self, session): self._session = session
    def parsePlan(self, text):
        plan_told(self._session, 100, sql_plan(self._session, text))
        return Parsed()

class State(Java):
    _way = '_jsparkSession.sessionState()'
    def __init__(self, session): self._session = session
    def sqlParser(self): return Parser(self._session)

class Session(Java):
    _way = '_jsparkSession'
    def __init__(self, session): self._session = session
    def sessionState(self): return State(self._session)

class Execution(Java):
    _way = '_jdf.queryExecution()'
    def __init__(self, frame): self._frame = frame
    def _plan(self, name, mode):
        frame = self._frame
        return Plan(self._way + '.' + name + '()', lambda: plan_told(frame._session, mode, frame._plan.to_proto(frame._session.client)))
    def analyzed(self): return self._plan('analyzed', 101)
    def optimizedPlan(self): return self._plan('optimizedPlan', 102)

class Frame(Java):
    _way = '_jdf'
    def __init__(self, frame): self._frame = frame
    def queryExecution(self): return Execution(self._frame)

class Configuration(Java):
    # The settings of Hadoop, of which only that of the local files is there from the start.
    _way = '_jsc.hadoopConfiguration()'
    def __init__(self): self._own = {'fs.defaultFS': 'file:///'}
    def get(self, name, default=None): return self._own.get(name, default)
    def set(self, name, value): self._own[name] = value
    def unset(self, name): self._own.pop(name, None)

class Path(Java):
    _way = '_jvm.org.apache.hadoop.fs.Path'
    def __init__(self, path, child=None):
        import re
        from pyspark.errors import IllegalArgumentException
        path = path.toString() if isinstance(path, Path) else path
        child = child.toString() if isinstance(child, Path) else child
        for p in (path,) if child is None else (path, child):
            if p is None: raise IllegalArgumentException('Can not create a Path from a null string')
            if p == '': raise IllegalArgumentException('Can not create a Path from an empty string')
        if child is not None: path = child if re.match('/|[A-Za-z][A-Za-z0-9+.-]*:', child) else path.rstrip('/') + '/' + child
        m = re.fullmatch('(?:([A-Za-z][A-Za-z0-9+.-]*):)?(?://([^/]*))?(.*)', path, re.S)
        self._scheme, self._host, path = m.group(1), m.group(2) or '', m.group(3)
        parts, whole = [], path.startswith('/') or bool(self._host)
        for p in path.split('/'):
            if p in ('', '.'): continue
            if p == '..' and parts and parts[-1] != '..': parts.pop()
            else: parts.append(p)
        self._path = ('/' if whole else '') + '/'.join(parts)
    def _front(self): return (self._scheme + ':' if self._scheme else '') + ('//' + self._host if self._host else '')
    def toString(self): return self._front() + self._path
    def getName(self): return self._path.rsplit('/', 1)[-1]
    def getParent(self):
        if self._path in ('/', ''): return None
        up = self._path.rsplit('/', 1)[0] if '/' in self._path else ''
        out = Path.__new__(Path)
        out._scheme, out._host, out._path = self._scheme, self._host, up or ('/' if self._path.startswith('/') else '')
        return out
    def isAbsolute(self): return self._path.startswith('/')
    def getFileSystem(self, conf):
        if self._scheme not in (None, 'file'): raise java_error('java.io.IOException', '[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: files of ' + self._scheme + ' through Hadoop. It has the files of this computer.')
        return Files()
    def __eq__(self, other): return isinstance(other, Path) and self.toString() == other.toString()
    def __hash__(self): return hash(self.toString())

class Status(Java):
    # A file or a folder as it is now.
    _way = '_jvm.org.apache.hadoop.fs.FileStatus'
    def __init__(self, path):
        self._at, known = path, os.stat(path)
        import stat
        self._folder, self._size, self._time = stat.S_ISDIR(known.st_mode), known.st_size, int(known.st_mtime * 1000)
    def getPath(self): return Path('file:' + self._at)
    def getLen(self): return self._size
    def isFile(self): return not self._folder
    def isDirectory(self): return self._folder
    def getModificationTime(self): return self._time
    def toString(self): return Java.__getattr__(self, 'toString')

class Listing(Java):
    # Java asks for each file when it gets to it. Here the names are read at once, and each file when it is asked for.
    _way = '_jvm.org.apache.hadoop.fs.RemoteIterator'
    def __init__(self, root, names): self._root, self._names = root, iter(names); self._step()
    def _step(self): self._next = next(self._names, None)
    def hasNext(self): return self._next is not None
    def next(self):
        if self._next is None: raise java_error('java.util.NoSuchElementException', 'No more entry in ' + self._root)
        out = Status(self._next)
        self._step()
        return out

class Files(Java):
    # The files of this computer, as LocalFileSystem of Hadoop has them: without those that hold its checksums.
    _way = '_jvm.org.apache.hadoop.fs.FileSystem'
    def _at(self, path):
        path = path if isinstance(path, Path) else Path(path)
        return os.path.abspath(path._path or '.')
    def _hides(self, name): return name.startswith('.') and name.endswith('.crc')
    def _there(self, path):
        at = self._at(path)
        if not os.path.exists(at): raise java_error('java.io.FileNotFoundException', 'File ' + path.toString() + ' does not exist')
        return at
    def _names(self, at): return [os.path.join(at, n) for n in sorted(os.listdir(at)) if not self._hides(n) and os.path.exists(os.path.join(at, n))]
    def exists(self, path): return os.path.exists(self._at(path))
    def getFileStatus(self, path): return Status(self._there(path))
    def listStatus(self, path):
        at = self._there(path)
        return [Status(n) for n in self._names(at)] if os.path.isdir(at) else [Status(at)]
    def listFiles(self, path, recursive):
        at = self._there(path)
        def files(folder):
            inner = []
            for n in self._names(folder):
                if not os.path.isdir(n): yield n
                elif recursive: inner.append(n)
            for n in inner: yield from files(n)
        return Listing(path.toString(), files(at) if os.path.isdir(at) else [at])

class Kept(Java):
    # The rows that somebody keeps in memory, one entry for each DataFrame.
    _way = '_jsc.getPersistentRDDs()'
    def __init__(self, names): self._all = names
    def size(self): return len(self._all)
    def isEmpty(self): return not self._all
    def values(self): return [KeptOne(n) for n in self._all]
    def __len__(self): return len(self._all)

class KeptOne(Java):
    _way = '_jsc.getPersistentRDDs().values()'
    def __init__(self, name): self._name = name
    def id(self): return int(self._name)

class JavaContext(Java):
    _way = '_jsc'
    CONF = Configuration()
    def __init__(self, session): self._session = session
    def hadoopConfiguration(self): return JavaContext.CONF
    def getPersistentRDDs(self):
        told = plan_told(self._session, 103, sql_plan(self._session, 'select 1')).split()
        return Kept(told + [str(1000000 + i) for i in range(sum(1 for r in Rows.kept if r._full))])
    def sc(self): return self

# The names that there are behind `_jvm`. Delta forgets what it knows of its tables: here nothing is kept that could be old.
KNOWN = {'org.apache.spark.sql.delta.DeltaLog.clearCache': lambda: None,
         'org.apache.hadoop.fs.Path': Path,
         'org.apache.hadoop.fs.FileSystem.get': lambda *a: Files(),
         'org.apache.hadoop.fs.FileSystem.getLocal': lambda conf: Files(),
         'org.apache.hadoop.conf.Configuration': Configuration}

def connect_session_module(m):
    from pyspark.sql.session import SparkSession as Classic
    # Programs ask whether a session is a SparkSession.
    m.SparkSession = type('SparkSession', (m.SparkSession, Classic), {'__module__': m.__name__})
    m.SparkSession._jvm = property(Package)
    m.SparkSession._jsc = property(JavaContext)
    m.SparkSession._jsparkSession = property(Session)
    m.SparkSession.sparkContext = property(lambda self: Context(self, self.__dict__.get('_ferrorod', {})))
    before = m.SparkSession.stop
    def stop(self):
        before(self)
        Server.close()
    m.SparkSession.stop = stop
    # PySpark closes the threads that all sessions share when a session is collected. That may happen in the middle of a question
    # of another session, which then waits forever or fails. The connection of a session closes itself.
    m.SparkSession.__del__ = lambda self: None
    def newSession(self):
        other = m.SparkSession(connection=self.client._builder if hasattr(self.client, '_builder') else os.environ['SPARK_REMOTE'])
        other.__dict__['_ferrorod'] = dict(self.__dict__.get('_ferrorod', {}))
        if '_ferrorod_near' in self.client.__dict__: near(other.client)
        return other
    m.SparkSession.newSession = newSession
    create = m.SparkSession.createDataFrame
    def createDataFrame(self, data, schema=None, samplingRatio=None, verifySchema=None):
        if isinstance(data, Rows): return frame_of(self, create, data, schema, samplingRatio, verifySchema)
        return create(self, data, schema, samplingRatio, verifySchema)
    createDataFrame.__doc__ = create.__doc__
    m.SparkSession.createDataFrame = createDataFrame

# FERROROD_COLUMNS=ask: the engine is asked for the columns of each DataFrame. =check: it is asked too, and nothing else may come out than what was worked out here.
COLUMNS = os.environ.get('FERROROD_COLUMNS', '')
# What was worked out here, what was asked, and what differed. `spark.conf.get` of ferrorod.schema.ways tells how the engine answered.
COUNTS = {'worked out': 0, 'remembered': 0, 'asked': 0}

def columns_rules(plans):
    # The columns after a step, from those before it: types(step(x)) = rule(types(x)). Only where nothing can be wrong with the step and nothing of it is left open, such as
    # which of two names is meant or which setting holds: a name here is the only one of its letters, large or small, and written as it is. None: the engine has to say it.
    from pyspark.sql import types as t
    from pyspark.sql.connect import expressions as x
    from pyspark.sql.connect.column import Column
    plain = (t.NumericType, t.StringType, t.BooleanType, t.DateType, t.TimestampType, t.TimestampNTZType, t.BinaryType)
    def simple(f): return isinstance(f.dataType, plain)
    def by_name(types):
        # The fields by their names, without those that are there twice.
        found, twice = {}, set()
        for f in types.fields:
            low = f.name.lower()
            if low in found: twice.add(low)
            found[low] = f
        for low in twice: found[low] = None
        return found
    def field(names, name):
        f = names.get(name.lower()) if type(name) is str and name.isascii() and name.replace('_', 'a').isalnum() else None
        return f if f is not None and f.name == name else None
    def said(e, names, child):
        # A column that is only named, perhaps with another name for it.
        if type(e) is x.ColumnAlias:
            if e._metadata is not None or len(e._alias) != 1: return None
            f = said(e._child, names, child)
            return f and t.StructField(e._alias[0], f.dataType, f.nullable, f.metadata)
        if type(e) is not x.ColumnReference or e._is_metadata_column or e._plan_id not in (None, child._plan_id): return None
        return field(names, e._unparsed_identifier)
    def same(p, types): return types
    def counted(name):
        def rule(p, types):
            n = getattr(p, name)
            return types if type(n) is int and 0 <= n < 2147483648 else None
        return rule
    def alias(p, types): return types if p._alias else None
    def hint(p, types): return types if p._name == 'broadcast' and not p._parameters else None
    def repartition(p, types): return types if type(p._num_partitions) is int and 0 < p._num_partitions < 2147483648 else None
    def deduplicate(p, types):
        if p.within_watermark: return None
        if p.all_columns_as_keys: return types if all(map(simple, types.fields)) else None
        names = by_name(types)
        for n in p.column_names:
            f = field(names, n)
            if f is None or not simple(f): return None
        return types if p.column_names else None
    def sort(p, types):
        names = by_name(types)
        for c in p.columns:
            e = c._expr
            f = said(e._child if type(e) is x.SortOrder else e, names, p._child)
            if f is None or not simple(f): return None
        return types
    def project(p, types):
        names, out = None, []
        for c in p._columns:
            e = c._expr
            if type(e) is x.UnresolvedStar:
                if e._unparsed_target is not None or e._plan_id not in (None, p._child._plan_id): return None
                out += types.fields
                continue
            if names is None: names = by_name(types)
            f = said(e, names, p._child)
            if f is None: return None
            out.append(f)
        return t.StructType(out) if out else None
    def drop(p, types):
        names, gone = by_name(types), set()
        for c in p._columns:
            if isinstance(c, Column): return None
            # A name that is not there is no mistake.
            if not (type(c) is str and c.isascii() and c.replace('_', 'a').isalnum()): return None
            if c.lower() in names:
                if field(names, c) is None: return None
                gone.add(c)
        return t.StructType([f for f in types.fields if f.name not in gone])
    def renamed(p, types):
        if len(p._colsMap) != 1: return None
        names = by_name(types)
        (old, new), = p._colsMap.items()
        f = field(names, old)
        if f is None or type(new) is not str: return None
        return t.StructType([t.StructField(new, g.dataType, g.nullable, g.metadata) if g is f else g for g in types.fields])
    def to_df(p, types):
        if len(p._cols) != len(types.fields) or not all(type(c) is str for c in p._cols): return None
        return t.StructType([t.StructField(c, f.dataType, f.nullable, f.metadata) for c, f in zip(p._cols, types.fields)])
    def union(p, types, other):
        if p.set_op != 'union' or len(types.fields) != len(other.fields): return None
        theirs = other.fields
        if p.by_name:
            a, b = by_name(types), by_name(other)
            theirs = [field(b, f.name) for f in types.fields if field(a, f.name) is not None]
            if len(theirs) != len(types.fields): return None
        out = []
        for f, g in zip(types.fields, theirs):
            if g is None or not simple(f) or f.dataType != g.dataType: return None
            out.append(f if f.nullable or not g.nullable else t.StructField(f.name, f.dataType, True))
        return t.StructType(out)
    def join(p, types, other):
        on = [p.on] if type(p.on) is str else p.on
        if not isinstance(on, list) or not on or len(set(on)) != len(on): return None
        how = plans.proto.Join.JoinType.Name(p.how)[10:]
        a, b = by_name(types), by_name(other)
        keys = [(field(a, n), field(b, n)) for n in on]
        if not all(f is not None and g is not None and simple(f) and f.dataType == g.dataType for f, g in keys): return None
        def rest(fields, open): return [t.StructField(f.name, f.dataType, True, f.metadata) if open and not f.nullable else f for f in fields if f.name not in on]
        if how in ('LEFT_SEMI', 'LEFT_ANTI'): return t.StructType([f for f, g in keys] + rest(types.fields, False))
        if how == 'FULL_OUTER': first = [t.StructField(f.name, f.dataType, True) for f, g in keys]
        elif how in ('INNER', 'LEFT_OUTER', 'RIGHT_OUTER'): first = [g if how == 'RIGHT_OUTER' else f for f, g in keys]
        else: return None
        return t.StructType(first + rest(types.fields, how in ('RIGHT_OUTER', 'FULL_OUTER')) + rest(other.fields, how in ('LEFT_OUTER', 'FULL_OUTER')))
    one = {'SubqueryAlias': alias, 'Limit': counted('limit'), 'Offset': counted('offset'), 'Hint': hint, 'Repartition': repartition, 'Deduplicate': deduplicate, 'Sort': sort,
        'Project': project, 'Drop': drop, 'WithColumnsRenamed': renamed, 'ToDF': to_df}
    one = {getattr(plans, n): f for n, f in one.items() if hasattr(plans, n)}
    two = {plans.SetOperation: ('other', union), plans.Join: ('right', join)}
    return one, two

# Steps whose columns hang on nothing but the step, the columns below it and what the session has set. The others read rows or tables for them, or nobody has looked.
MEANT = ('Aggregate CollectMetrics Deduplicate Drop Filter Hint Join Limit NADrop NAFill NAReplace Offset Project Range Repartition RepartitionByExpression Sample SetOperation Sort SubqueryAlias '
    'Tail ToDF ToSchema Unpivot WithColumns WithColumnsRenamed').split()
# So many are remembered, as the engine remembers steps (src/engine/ways.blood), and those of them that were asked for again longer.
REMEMBERED = {'large': 1}.get(os.environ.get('FERROROD_PATHS'), 4096)
# Set while a step is written without those below it: a list, to which each name adds the number of the DataFrame that it means, or None.
SHAPE = threading.local()

class NoMeaning(Exception): pass

class Meanings:
    # What the engine said about the columns of a step, by what the step says, what is below it and what is set. Two steps that agree in all of this have the same columns,
    # so the second one is not asked for. See spec/Meanings.lean. A mistake is never remembered. What is below has a number here, its class: equal numbers, equal meaning.
    def __init__(self): self.young, self.old, self.classes, self.world, self.conf, self.epoch = {}, {}, 0, 0, {}, 0
    def entry(self, key):
        # The class, and the types as soon as somebody knows them.
        e = self.young.get(key)
        if e is not None: return e
        e = self.old.pop(key, None)
        if e is None: e = [self.fresh(), None]
        if len(self.young) >= REMEMBERED: self.old, self.young = self.young, {}
        self.young[key] = e
        return e
    def fresh(self): self.classes += 1; return self.classes
    def below(self, plan):
        from pyspark.sql.connect.plan import LogicalPlan
        found = []
        for x in vars(plan).values():
            if isinstance(x, LogicalPlan) and not any(x is y for y in found): found.append(x)
        return found
    def places(self, below):
        # The numbers of all DataFrames below in the order of their first place, and where one of them comes again.
        place, again, todo = {}, [], list(reversed(below))
        while todo:
            x = todo.pop()
            if x._plan_id in place: again.append((len(place), place[x._plan_id])); continue
            place[x._plan_id] = len(place)
            todo.extend(reversed(self.below(x)))
        return place, tuple(again)
    def key(self, plan, client):
        if type(plan).__name__ == 'LocalRelation': return 'rows', plan._schema, None if plan._table is None else plan._table.schema.serialize().to_pybytes()
        own = getattr(type(plan).plan, '_ferrorod_own', None)
        if own is None or type(plan).__name__ not in MEANT or plan._references or getattr(plan, '_pivot_col', None) is not None or getattr(plan, '_pivot_column', None) is not None: return None
        below = self.below(plan)
        SHAPE.names = names = []
        try: made = own(plan, client)
        except Exception: return None
        finally: SHAPE.names = None
        made.common.ClearField('plan_id')
        again = ()
        if len(below) == 1 and all(n is None or n == below[0]._plan_id for n in names): names = [n if n is None else 0 for n in names]
        elif below:
            place, again = self.places(below)
            if any(n is not None and n not in place for n in names): return None
            names = [n if n is None else place[n] for n in names]
        return self.world, made.SerializeToString(deterministic=True), tuple(names), again, tuple(self.class_of(x, client) for x in below)
    def class_of(self, plan, client):
        todo = []
        while plan is not None and '_ferrorod_class' not in vars(plan): todo.append(plan); plan = plan._child
        for x in reversed(todo):
            key = self.key(x, client)
            x._ferrorod_class = self.fresh() if key is None else self.entry(key)[0]
        return (todo[0] if todo else plan)._ferrorod_class
    def told(self, number, request):
        # What a setting is, and which types a text names: createDataFrame asks for both, for each DataFrame.
        if COLUMNS == 'ask': return None
        if number == 0 and request.WhichOneof('analyze') == 'ddl_parse': return self.entry((self.world, 'types', request.ddl_parse.ddl_string))
        if number != 2 or request.operation.WhichOneof('op_type') in ('set', 'unset'): return None
        what = request.operation.SerializeToString(deterministic=True)
        # These tell how the session is now.
        return None if b'ferrorod.' in what else self.entry((self.world, 'setting', what))
    def asked(self, number, request):
        # After a request that may have changed what a step means. Whoever sets the same again has the same again.
        if number == 2:
            op = request.operation
            what = op.WhichOneof('op_type')
            if what == 'set': self.conf.update((p.key, p.value) for p in op.set.pairs)
            elif what == 'unset':
                for k in op.unset.keys: self.conf.pop(k, None); self.conf[k + ' unset'] = ''
            else: return
        elif number == 1 and request.plan.WhichOneof('op_type') == 'command':
            c = request.plan.command
            what = c.WhichOneof('command_type')
            if what in ('write_operation', 'write_operation_v2', 'create_dataframe_view', 'checkpoint_command'): return
            if what == 'sql_command' and not changes_meaning(c.sql_command.input.sql.query or c.sql_command.sql or c.sql_command.input.with_relations.root.sql.query): return
            self.epoch += 1
        else: return
        self.world = self.entry(('world', self.epoch, tuple(sorted(self.conf.items()))))[0]

TEXTS = ('select with values from create insert drop merge update delete describe desc show explain truncate alter cache uncache refresh analyze optimize vacuum restore').split()

def changes_meaning(text):
    # Whether this text may change a setting, a function or a variable. Tables and views are asked for anew by everyone who reads one.
    low = text.lower()
    first = low.split(None, 1)
    return not first or first[0] not in TEXTS or any(w in low for w in ('function', 'variable', 'execute'))

def asks_tables(text):
    low = text.lower()
    return any(w in low for w in ('select', 'from', 'table', 'values'))

def expressions_module(m):
    # See SHAPE. What has a plan, a program of its own or a table in it has no meaning that could be told from its bytes.
    import copy
    def named(before):
        def to_plan(self, session):
            names = getattr(SHAPE, 'names', None)
            if names is None: return before(self, session)
            names.append(self._plan_id)
            if self._plan_id is not None: self = copy.copy(self); self._plan_id = None
            return before(self, session)
        return to_plan
    def refusing(before, when):
        def to_plan(self, session):
            if getattr(SHAPE, 'names', None) is not None and when(self): raise NoMeaning()
            return before(self, session)
        return to_plan
    for name in ('ColumnReference', 'UnresolvedStar', 'UnresolvedRegex'):
        if hasattr(m, name): getattr(m, name).to_plan = named(getattr(m, name).to_plan)
    for name, when in (('SubqueryExpression', lambda e: True), ('CommonInlineUserDefinedFunction', lambda e: True), ('SQLExpression', lambda e: asks_tables(e._expr))):
        if hasattr(m, name): getattr(m, name).to_plan = refusing(getattr(m, name).to_plan, when)

def asked_near(plan, session):
    client = session.client
    ask = client.__dict__.get('_ferrorod_types_of')
    types = ask(plan) if ask else None
    # With a mistake it is asked as PySpark does it, which makes the error of it.
    return client._ferrorod_schema(plan.to_proto(client)) if types is None else types

def types_told(plans, asking):
    # Gives the function that knows the columns of a plan. `asking`: asks the engine.
    try: one, two = columns_rules(plans)
    except (ImportError, AttributeError): one, two = {}, {}
    def known(plan, session):
        # A plan never changes once it is made, and its names mean for good what they meant then.
        types = plan.__dict__.get('_ferrorod_types')
        return told(plan, session) if types is None else types
    def worked_out(plan, session):
        rule, pair = one.get(type(plan)), two.get(type(plan))
        if rule is None and pair is None or plan._child is None: return None
        try:
            below = [known(plan._child, session)]
            if rule is None: below.append(known(getattr(plan, pair[0]), session))
            # A column that `withColumn` copies shows the metadata of the other one until the next step, and then no more. That cannot be seen in the columns.
            if any(f.metadata for types in below for f in types.fields): return None
            return (rule or pair[1])(plan, *below)
        # Another PySpark, or something is wrong below, which the whole says better.
        except Exception: return None
    def meant(plan, session):
        meanings = session.client.__dict__.get('_ferrorod_meanings')
        if meanings is None or COLUMNS == 'ask': return None
        try: key = meanings.key(plan, session.client)
        except Exception: return None
        if key is None: return None
        entry = meanings.entry(key)
        plan._ferrorod_class = entry[0]
        return entry
    def told(plan, session):
        types = plan.__dict__.get('_ferrorod_types')
        if types is not None: return types
        said = session.client.__dict__.get('_ferrorod_said', {}).pop(plan._plan_id, None)
        if said is not None: plan.__dict__.update(said); return plan._ferrorod_types
        asks = COLUMNS == 'ask' or '_ferrorod_ask' in session.client.__dict__
        types = None if asks else worked_out(plan, session)
        entry = meant(plan, session) if types is None and not asks else None
        if entry is not None: types = entry[1]
        how = 'worked out' if entry is None else 'remembered'
        if types is None or COLUMNS == 'check':
            COUNTS['asked'] += 1
            try: right = asking(plan, session)
            except Exception as e:
                if types is not None: raise AssertionError('ferrorod: worked out ' + types.json() + ' where the engine says ' + str(e)) from e
                raise
            if types is not None and types.json() != right.json(): raise AssertionError('ferrorod: worked out ' + types.json() + ' where the engine says ' + right.json())
            if types is not None: COUNTS[how] += 1
            types = right
        else: COUNTS[how] += 1
        if entry is not None: entry[1] = types
        plan._ferrorod_types = types
        return types
    return told

def column_module(m):
    # A client of Connect sends nothing of this, and here it is needed to know what may be unknown for now.
    def outer(self):
        import copy
        e = copy.copy(self._expr)
        e._outer = True
        return m.Column(e)
    if hasattr(m.Column, 'outer'): m.Column.outer = outer

def waits_for_outer(plan):
    # With a JVM a DataFrame with `.outer()` is not looked at until it stands in a subquery or on the right of a lateral join, which has the other columns.
    # So these two are left out: in them it is closed.
    from pyspark.sql.connect.plan import LogicalPlan
    from pyspark.sql.connect.expressions import Expression
    from pyspark.sql.connect.column import Column
    todo, seen = [plan], set()
    while todo:
        x = todo.pop()
        if isinstance(x, (list, tuple)): todo.extend(x); continue
        if not isinstance(x, (LogicalPlan, Expression, Column)) or id(x) in seen: continue
        seen.add(id(x))
        own = vars(x)
        if own.get('_outer'): return True
        closed = ('_references', 'right') if type(x).__name__ == 'LateralJoin' else ('_plan',) if type(x).__name__ == 'SubqueryExpression' else ('_references',)
        todo.extend(v for k, v in own.items() if k not in closed)
    return False

def dataframe_module(m):
    # With a JVM a mistake is found where it is made, and not when somebody wants the rows.
    kind = m.DataFrame
    before = kind.__init__
    # PySpark makes a copy of the types for everyone who asks. For the names, and to find a mistake, none is needed.
    own = '_schema' if hasattr(kind, '_schema') else 'schema'
    def init(self, plan, session):
        # `__new__` has called this already, and Python calls it again.
        if self.__dict__.get('_plan') is plan and self.__dict__.get('_session') is session: return
        before(self, plan, session)
        if type(plan).__name__ in ('LocalRelation', 'CachedLocalRelation', 'Range'): return
        try: getattr(self, own)
        except Exception as e:
            # A mistake in the rows is found when somebody wants them.
            from pyspark.errors import AnalysisException
            if isinstance(e, AnalysisException) and 'UNSUPPORTED_FEATURE' not in str(e) and not waits_for_outer(plan): raise
    kind.__init__ = init
    kind.rdd = property(lambda self: Rows(self.collect))
    kind._jdf = property(Frame)
    # PySpark keeps the answers of these for good, and each DataFrame with them, also after groupBy('a.b'). Here the DataFrame has them itself.
    # With a JVM it plans once, and then names the same files again, but isEmpty() is a new question each time.
    def in_itself(name, ask):
        @functools.wraps(ask)
        def asked(self):
            own = self.__dict__.setdefault('_ferrorod_said', {})
            if name not in own: own[name] = ask(self)
            return own[name]
        return asked
    for name, method in list(vars(kind).items()):
        if hasattr(method, 'cache_info') and hasattr(method, '__wrapped__'):
            setattr(kind, name, method.__wrapped__ if name == 'isEmpty' else in_itself(name, method.__wrapped__))
    if own == 'schema': return
    kind.columns = property(lambda self: [f.name for f in self._schema.fields])
    if '_cached_schema_serialized' not in before.__code__.co_names: return
    # The bytes from which copies are made are written when somebody wants the first copy.
    whole = kind.schema.fget
    from pyspark.sql.connect import plan as plans
    told = types_told(plans, asked_near)
    def types(self):
        if self._cached_schema is None: self._cached_schema = told(self._plan, self._session)
        return self._cached_schema
    def schema(self):
        if self._cached_schema_serialized is None:
            from pyspark.serializers import CPickleSerializer
            try: self._cached_schema_serialized = CPickleSerializer().dumps(self._schema)
            except Exception: pass
        return whole(self)
    kind._schema, kind.schema = property(types), property(schema)

def plan_module(m):
    # The server keeps the steps of a DataFrame, and the views that it was made from with their rows, for as long as the program has the
    # DataFrame. It cannot see when that ends, so it is told.
    keep_messages(m)
    walk_once(m)

    # A message that is given to the constructor of another one is written as bytes and read again, and then only 100 levels may be
    # nested, which a DataFrame of 50 steps has. Copied, they may be as many as the server takes.
    def command(self, session):
        cmd = m.proto.Command()
        at = cmd.checkpoint_command
        at.relation.CopyFrom(self._child.plan(session))
        at.local, at.eager = self._local, self._eager
        if getattr(self, '_storage_level', None) is not None: at.storage_level.CopyFrom(m.storage_level_to_proto(self._storage_level))
        return cmd
    m.Checkpoint.command = command
    def with_relations(self, root, session):
        if not self._references: return root
        plan = m.proto.Relation()
        plan.common.plan_id = self._plan_id_with_rel
        plan.with_relations.root.CopyFrom(root)
        for r in self._references: plan.with_relations.references.add().CopyFrom(r.plan(session))
        return plan
    if hasattr(m.LogicalPlan, '_with_relations'): m.LogicalPlan._with_relations = with_relations

# A step that the server is asked to keep: its message begins with this and its number. See src/connect/shared.blood.
KEEP = 'ferrorod keep'
# A message with so many bytes is not kept here. FERROROD_PATHS: see src/engine/ways.blood.
KEPT_PLAN = {'large': 1, 'small': 1 << 60}.get(os.environ.get('FERROROD_PATHS'), 200000)

def keep_messages(m):
    # A DataFrame of 50 steps is asked for its types after each one, and each time all steps before would be written out again. A step never
    # changes once it is made, so the server keeps it, and what is made from it has only its number. A client that is not one of ours, or
    # not yet, gets the whole message, which is kept here unless it is large.
    kept = weakref.WeakKeyDictionary()
    # Set while a step of another library is written, such as one of Delta: the server cannot look for the numbers of steps in its bytes.
    alone = threading.local()
    nothing = m.proto.Relation()
    def number(plan): return plan.__dict__.get('_plan_id_with_rel') or plan._root_plan_id
    def keeping(before):
        def plan(self, session):
            if getattr(SHAPE, 'names', None) is not None: return nothing
            if getattr(alone, 'on', False): return before(self, session)
            mine = kept.get(self)
            known = session.__dict__.get('_ferrorod_known')
            if mine is not None and mine[0]() is session:
                if known is None or mine[2] or number(self) not in known: return mine[1]
            elif known is not None and number(self) in known: pass
            else:
                made = before(self, session)
                if known is not None and made.common.plan_id == number(self): made.common.source_info = KEEP
                if made.ByteSize() < KEPT_PLAN: kept[self] = (weakref.ref(session), made, False)
                return made
            short = m.proto.Relation()
            short.common.plan_id = number(self)
            kept[self] = (weakref.ref(session), short, True)
            return short
        plan._ferrorod_own = before
        return plan
    def reduce(before):
        def reduce(self, protocol):
            # A copy has the same number, and nobody counts the copies: such a number stays.
            self._ferrorod_copied = True
            return before(self, protocol)
        return reduce
    def gone(self):
        if self.__dict__.get('_ferrorod_copied'): return
        named = isinstance(self, (m.Read, m.SQL, m.CachedRelation))
        for name in ('_root_plan_id', '_plan_id_with_rel'):
            number = self.__dict__.get(name)
            if number is None: continue
            for client, numbers in list(GONE.items()):
                known = client.__dict__.get('_ferrorod_known', ())
                if not named and number not in known: continue
                numbers.append(number)
                if number in known: known.discard(number)
    def in_full(before):
        def write(self, session):
            was, alone.on = getattr(alone, 'on', False), True
            try: return before(self, session)
            finally: alone.on = was
        return write
    def init_subclass(kind, **k):
        super(m.LogicalPlan, kind).__init_subclass__(**k)
        for name in ('plan', 'command'):
            if name in vars(kind): setattr(kind, name, in_full(vars(kind)[name]))
    m.LogicalPlan.__init_subclass__ = classmethod(init_subclass)
    # The rest have no message of their own, or one that says only where the server has the rows.
    own = ('CachedLocalRelation', 'CachedRelation', 'CachedRemoteRelation', 'LogicalPlan')
    for kind in list(vars(m).values()):
        if not isinstance(kind, type) or not issubclass(kind, m.LogicalPlan): continue
        if kind.__name__ not in own and 'plan' in vars(kind): kind.plan = keeping(kind.plan)
        elif kind is not m.CachedRelation: continue
        if '__del__' in vars(kind): continue
        kind.__reduce_ex__, kind.__del__ = reduce(kind.__reduce_ex__), gone

def walk_once(m):
    # Before each action PySpark looks for observe() in all steps, and in one that is there twice it looks twice, with all that is below it.
    # Where it finds the same observation in both, it fails, which Spark does not.
    observed = []
    made = m.CollectMetrics.__init__
    def init(self, *a, **k):
        observed.append(True)
        made(self, *a, **k)
    m.CollectMetrics.__init__ = init
    both = [kind for kind in vars(m).values() if isinstance(kind, type) and 'observations' in vars(kind) and kind not in (m.LogicalPlan, m.CollectMetrics)]
    def observations(self):
        found = {}
        if not observed: return found
        from pyspark.sql.connect.observation import Observation
        todo, seen = [self], set()
        while todo:
            plan = todo.pop()
            if plan is None or id(plan) in seen: continue
            seen.add(id(plan))
            if isinstance(plan, m.CollectMetrics) and isinstance(plan._observation, Observation): found[str(plan._observation._name)] = plan._observation
            todo.append(plan._child)
            if type(plan) in both: todo.append(getattr(plan, 'right', None) or getattr(plan, 'other', None))
        return found
    for kind in [m.LogicalPlan, m.CollectMetrics] + both: kind.observations = property(observations)

def errors_module(m):
    # PySpark notes for every column from which line of the program it comes, looks for IPython each time, and sends it all along with
    # each question. Nothing here says it to anybody.
    if hasattr(m, 'is_debugging_enabled'): m.is_debugging_enabled = lambda: False

def client_module(m):
    # PySpark asks a server that is gone for ten minutes. This one was started here and does not come back.
    patient = m.DefaultPolicy.can_retry
    def can_retry(self, e):
        if Server.process is not None and Server.owner == os.getpid() and patient(self, e): Server.alive(0.2)
        return patient(self, e)
    m.DefaultPolicy.can_retry = can_retry
    # The name of the client is text that every request has.
    def telling(before):
        def request(self, *a, **k):
            req = before(self, *a, **k)
            numbers, told = GONE.setdefault(self, []), []
            while numbers and len(told) < 5000: told.append(str(numbers.pop()))
            if TIES: req.client_type += asked_at()
            if told: req.client_type += ' ferrorod-gone:' + ','.join(told)
            return req
        return request
    for name in ('_execute_plan_request_with_metadata', '_analyze_plan_request_with_metadata'):
        setattr(m.SparkConnectClient, name, telling(getattr(m.SparkConnectClient, name)))


    before = m.SparkConnectClient.schema
    def schema(self, plan):
        # PySpark gets ready to ask again and again, which takes longer than the answer. For a mistake it may.
        if '_ferrorod_near' not in self.__dict__: return before(self, plan)
        req = self._analyze_plan_request_with_metadata()
        req.schema.plan.CopyFrom(plan)
        try: resp = self._stub.AnalyzePlan(req, metadata=self._builder.metadata())
        except m.grpc.RpcError: return before(self, plan)
        self._verify_response_integrity(resp)
        return m.AnalyzeResult.fromProto(resp).schema
    m.SparkConnectClient.schema, m.SparkConnectClient._ferrorod_schema = schema, before

MEANS = bytes([162, 6, 16])
CALLS = {'AnalyzePlan': 'AnalyzePlanResponse', 'ExecutePlan': 'ExecutePlanResponse', 'Config': 'ConfigResponse', 'FetchErrorDetails': 'FetchErrorDetailsResponse'}

def near(client):
    # Puts the pipes in the place of gRPC for this client.
    if '_ferrorod_near' in client.__dict__ or '_internal_stub' not in client.__dict__: return
    import grpc
    from pyspark.sql.connect.proto import base_pb2
    far = client._internal_stub
    codes = {c.value[0]: c for c in grpc.StatusCode}

    class Wrong(grpc.RpcError):
        # An error as gRPC has it.
        def __init__(self, code, text, details): self._code, self._text, self._details = codes[code], text.decode(), details
        code = lambda self: self._code
        details = lambda self: self._text
        trailing_metadata = lambda self: (('grpc-status-details-bin', self._details),) if self._details else ()
        __str__ = lambda self: str(self._code) + ': ' + self._text

    class Near:
        def __getattr__(self, name): return getattr(far, name)

    # The steps that the server has kept. They are found in the bytes of a question after it was answered.
    known = client._ferrorod_known = set()
    mark = bytes([10, len(KEEP)]) + KEEP.encode() + bytes([16])
    def learn(question):
        at = question.find(mark)
        while at >= 0:
            at += len(mark)
            number = far = 0
            while question[at] > 127: number, far, at = number + (question[at] - 128 << far), far + 7, at + 1
            known.add(number + (question[at] << far))
            at = question.find(mark, at)

    from pyspark.sql.connect.client.core import AnalyzeResult
    # The types of an answer by its bytes, for as long as somebody has them. Nobody changes them: a program gets copies.
    read = weakref.WeakValueDictionary()
    def sized(tag, body):
        out, n = bytes([tag]), len(body)
        while n > 127: out, n = out + bytes([n & 127 | 128]), n >> 7
        return out + bytes([n]) + body
    def types_of(plan):
        # A question for the types is written and read here without the many steps that PySpark has for questions of every kind. In AnalyzePlanRequest `schema` is the field 4, and in both below it the field 1.
        question = client._analyze_plan_request_with_metadata().SerializeToString() + sized(34, sized(10, plan.to_proto(client).SerializeToString()))
        a = Server.ask(0, question)
        if a is None or a[0]: return None
        learn(question)
        said = a[1][0]
        # What a source of rows is for the steps above it, see `Session.meant`: the field 100 with 16 bytes.
        if said[:3] == MEANS: plan._ferrorod_class, said = meanings.entry(('source', type(plan).__name__, said[3:19]))[0], said[19:]
        types = read.get(said)
        if types is None: types = read[said] = AnalyzeResult.fromProto(base_pb2.AnalyzePlanResponse.FromString(said)).schema
        return types
    client._ferrorod_types_of = types_of
    # A text that is a query is only asked for its columns, which finds all its mistakes: then nothing is left to run. Anything else, and every mistake, goes the way of PySpark.
    said = client._ferrorod_said = {}
    run = client.execute_command
    class Query: pass
    def execute_command(command, *a, **k):
        if command.WhichOneof('command_type') == 'sql_command' and COLUMNS != 'ask':
            # With DataFrames in it the text ends what is kept of them, which only the command does.
            of = command.sql_command.input
            text = of.sql.query.split(None, 1)
            if text and text[0].lower() in ('select', 'with'):
                plan, query = base_pb2.Plan(), Query()
                plan.root.CopyFrom(of)
                query.to_proto = lambda client: plan
                types = types_of(query)
                if types is not None:
                    COUNTS['asked'] += 1
                    del query.to_proto
                    query._ferrorod_types = types
                    said.clear(); said[of.common.plan_id] = vars(query)
                    return None, {}, None
        return run(command, *a, **k)
    client.execute_command = execute_command
    meanings = client._ferrorod_meanings = Meanings()
    def calling(number, name, kind):
        many, away = name == 'ExecutePlan', getattr(far, name)
        def call(self, request, **k):
            known = meanings.told(number, request)
            if known is not None and known[1] is not None:
                # It may have been about to say which DataFrames are gone. The next one says it.
                if ' ferrorod-gone:' in request.client_type: GONE[client].extend(int(n) for n in request.client_type.split(' ferrorod-gone:')[1].split(','))
                return kind.FromString(known[1])
            question = request.SerializeToString()
            a = Server.ask(number, question)
            if a is None: return away(request, **k)
            meanings.asked(number, request)
            if a[0]: raise Wrong(a[0], *a[1])
            learn(question)
            if known is not None: known[1] = a[1][0]
            return map(kind.FromString, a[1]) if many else kind.FromString(a[1][0])
        return call
    for number, (name, kind) in enumerate(CALLS.items()): setattr(Near, name, calling(number, name, getattr(base_pb2, kind)))
    client._internal_stub = Near()
    # After Ctrl-C, PySpark asks the server to stop before it tells the program. Here the work comes to its own end, and the next question waits for that.
    client.interrupt_operation = lambda operation: []
    # That is for a connection that may break in the middle of an answer.
    client._use_reattachable_execute = False
    client._ferrorod_near = True

def delta_module(m):
    # Programs that import DeltaTable from delta.tables ask whether they were given one.
    from delta.tables import DeltaTable as Classic
    own = m.DeltaTable
    def there(table):
        # A JVM looks for the table at once, and a server only when somebody asks for its rows.
        table.toDF().schema
        return table
    def for_path(cls, sparkSession, path, hadoopConf=dict()): return there(m.DeltaTable(sparkSession, path=path, hadoopConf=hadoopConf))
    def for_name(cls, sparkSession, tableOrViewName): return there(m.DeltaTable(sparkSession, tableOrViewName=tableOrViewName))
    def is_one(cls, sparkSession, identifier): return bool(own.isDeltaTable(sparkSession, identifier))
    for new, old in ((for_path, own.forPath), (for_name, own.forName), (is_one, own.isDeltaTable)): new.__name__, new.__doc__ = old.__name__, old.__doc__
    m.DeltaTable = type('DeltaTable', (own, Classic), {'__module__': m.__name__, '__doc__': own.__doc__, 'forPath': classmethod(for_path), 'forName': classmethod(for_name), 'isDeltaTable': classmethod(is_one)})

def pytest_module(m):
    # One line at the end of pytest, and none when there is nothing to say. With xdist only the one who starts the others comes here, and the files are theirs.
    import glob, json
    seed = os.environ.get('FERROROD_SHUFFLE', '')
    def sizes():
        files = glob.glob('*'.join(glob.escape(p) for p in TIES.split('%p'))) if TIES not in ('', '-') else []
        return {f: os.path.getsize(f) for f in files}
    def known():
        if TIES in ('', '-') or not os.environ.get('FERROROD_TIES_KNOWN'): return set()
        with open(os.environ['FERROROD_TIES_KNOWN'], encoding='utf-8') as f: return {json.loads(l)['name'] for l in f if l.strip()}
    start, last = m.TerminalReporter.__init__, m.TerminalReporter.summary_stats
    def __init__(self, *a, **k):
        start(self, *a, **k)
        self._ferrorod_before = sizes()
    def places():
        open_ones, kinds, others, met, unknown, where = set(), {}, {'rows': set(), 'bits': set()}, set(), 0, []
        for name, size in sorted(sizes().items()):
            with open(name, encoding='utf-8') as f:
                f.seek(places.before.get(name, 0))
                own = [json.loads(l) for l in f if l.startswith('{') and l.endswith('}' + chr(10))]
            if any(l['level'] in ('open', 'not checked') for l in own): where.append(name)
            for l in own:
                unknown += l['level'] == 'not checked'
                if l['level'] == 'known': met.add(l['name'])
                if l['level'] != 'open': continue
                if l['kind'] in others: others[l['kind']].add(l['name'])
                elif l['name'] not in open_ones: open_ones.add(l['name']); kinds[l['kind']] = kinds.get(l['kind'], 0) + 1
        said = []
        if open_ones: said.append('%d %s (%s)' % (len(open_ones), 'places show an open order' if len(open_ones) > 1 else 'place shows an open order', ', '.join('%d %s' % (n, k) for k, n in sorted(kinds.items(), key=lambda x: (-x[1], x[0])))))
        for kind, what in (('rows', 'all rows in one'), ('bits', 'the last digits of a sum')):
            if others[kind]: said.append('%d only %s' % (len(others[kind]), what))
        if unknown: said.append('%d not checked' % unknown)
        listed = known()
        if listed:
            gone = sorted(listed - met)
            said.append('%d of %d known ones passed over' % (len(listed & met), len(listed)))
            if gone: said[-1] += ', no query met ' + ' '.join(gone)
        return ', '.join(said) + (': ' + (where[0] if len(where) == 1 else '%d files like %s' % (len(where), TIES)) if where else '') if said else ''
    def summary_stats(self):
        places.before = self._ferrorod_before
        said = places()
        if said: self.write_line('ferrorod: ' + said)
        if seed and (self.stats.get('failed') or self.stats.get('error')): self.write_line('ferrorod: open orders were shuffled with FERROROD_SHUFFLE=%s, which gives the same ones again' % seed)
        last(self)
    m.TerminalReporter.__init__, m.TerminalReporter.summary_stats = __init__, summary_stats

class Reasons:
    # Loaded when the first assertion fails: a program in which none fails does not pay for it.
    own = None
    @classmethod
    def of(cls, error, began):
        # Whether each row has a partner, None if nobody knows, and what to say.
        if cls.own is None:
            loading, own = time.thread_time(), {'__name__': 'ferrorod_rows'}
            with open(os.path.join(HERE, 'ferrorod_rows.py'), encoding='utf-8') as f: exec(compile(f.read(), f.name, 'exec'), own)
            cls.own, cls.loading = own, time.thread_time() - loading
            began += cls.loading
        at = error.__traceback__
        while at is not None and not (at.tb_frame.f_code.co_name == 'assertDataFrameEqual' and 'compare_rows' in at.tb_frame.f_code.co_varnames + at.tb_frame.f_code.co_cellvars): at = at.tb_next
        if at is None: return None, ''
        # It may take as long again as the assertion has taken, and as long as it took to load this.
        return cls.own['reason'](at.tb_frame.f_locals, time.thread_time() - began + cls.loading)

    @staticmethod
    def noted(line):
        # `ferrorod run` tells of them at the end. What cannot be told does not pass.
        try:
            with open(os.path.join(HERE, 'matched'), 'a', encoding='utf-8') as f: f.write(line + chr(10))
        except OSError: return False
        return True

def testing_module(m):
    # A failed assertDataFrameEqual says why: see python/rows.py. It fails where it fails in Spark, unless the user asked for something else.
    spark = m.assertDataFrameEqual
    @functools.wraps(spark)
    def assertDataFrameEqual(*a, **k):
        __tracebackhide__ = True
        began = time.thread_time()
        try: return spark(*a, **k)
        except m.PySparkAssertionError as e:
            if getattr(e, '_errorClass', '') != 'DIFFERENT_ROWS': raise
            try: equal, why = Reasons.of(e, began)
            except Exception as wrong: equal, why = None, 'ferrorod: why the rows differ could not be worked out: %s: %s. This is a mistake in ferrorod.' % (type(wrong).__name__, wrong)
            if equal and os.environ.get('FERROROD_MATCH_ROWS') == '1' and Reasons.noted(' '.join(line_of_program()).strip()): return None
            if why: e._message += chr(10) * 2 + why
            raise
    m.assertDataFrameEqual = assertDataFrameEqual

CHANGES = {'pyspark.testing.utils': testing_module, '_pytest.terminal': pytest_module, 'delta.connect.tables': delta_module, 'pyspark.errors.utils': errors_module, 'pyspark.sql.connect.plan': plan_module, 'pyspark.sql.connect.expressions': expressions_module, 'pyspark.sql.connect.client.core': client_module, 'pyspark.sql.session': session_module, 'pyspark.sql.connect.session': connect_session_module, 'pyspark.sql.connect.dataframe': dataframe_module, 'pyspark.sql.connect.column': column_module, 'pyspark.sql.connect.readwriter': readwriter_module}

class Finder:
    # Changes a module right after it is loaded.
    @staticmethod
    def find_spec(name, path=None, target=None):
        change = CHANGES.pop(name, None)
        if change is None: return None
        spec = importlib.util.find_spec(name)
        if spec is None or spec.loader is None: return spec
        load = spec.loader.exec_module
        def exec_module(module):
            load(module)
            change(module)
        spec.loader.exec_module = exec_module
        return spec

if PROGRAM: mark('seen')
others()
# A program that names a server of its own gets that one.
if PROGRAM and 'SPARK_REMOTE' not in os.environ:
    os.environ['SPARK_CONNECT_MODE_ENABLED'] = '1'
    sys.meta_path.insert(0, Finder)
'''
assert '"' not in code and '\\' not in code and '$' not in code
open('src/connect/beside.blood','w').write('''/// What `ferrorod run` lays beside a Python program, which has sessions with a master and knows nothing of a server.
///
/// It is Python, because it changes PySpark while that is loaded: python/beside.py writes this file.
namespace ferrorod

const BESIDE: str = "'''+code.strip('\n')+'''
"
''')
