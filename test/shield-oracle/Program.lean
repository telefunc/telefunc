/-
The proven algorithm of `Shield.lean` as a program, for `compare.ts`. It reads a table (a line starting with `T`) and
values (each a line that starts with `V`), and answers each value with a line. Nothing is proven about this file: it only
reads and writes text.
-/
import Shield
open Shield

/-! ## Numbers: what `Number()` reads and what `String()` writes

Right for the texts that `compare.ts` makes: ASCII, up to 15 digits, and no number close to the largest or the smallest
one that JavaScript has. A larger one is infinite. -/

def dropZeros (digits : List Char) : List Char := (digits.reverse.dropWhile (· = '0')).reverse

/-- `digits` × 10 ^ (`point` - the number of digits), as ECMAScript's `Number::toString` writes it -/
def writeNumber (digits : List Char) (point : Int) : List Char :=
  let count : Int := digits.length
  let zeros (n : Int) := List.replicate n.toNat '0'
  if count ≤ point ∧ point ≤ 21 then digits ++ zeros (point - count)
  else if 0 < point ∧ point ≤ 21 then digits.take point.toNat ++ ['.'] ++ digits.drop point.toNat
  else if -6 < point ∧ point ≤ 0 then ['0', '.'] ++ zeros (-point) ++ digits
  else
    let exponent := point - 1
    let sign := if exponent < 0 then '-' else '+'
    let head := if digits.length = 1 then digits else digits.take 1 ++ ['.'] ++ digits.drop 1
    head ++ ['e', sign] ++ (toString exponent.natAbs).toList

def readNat (digits : List Char) : Option Int :=
  if digits ≠ [] && digits.all Char.isDigit then (String.ofList digits).toNat?.map Int.ofNat else none

def readExponent : List Char → Option Int
  | [] => some 0
  | c :: rest =>
    if c ≠ 'e' && c ≠ 'E' then none
    else match rest with
      | '+' :: digits => readNat digits
      | '-' :: digits => (readNat digits).map (- ·)
      | digits => readNat digits

/-- The number without a sign that `text` writes: `(digits, point)` as for `writeNumber`, no digits for 0 -/
def readDecimal (text : List Char) : Option (List Char × Int) :=
  let whole := text.takeWhile Char.isDigit
  let rest := text.drop whole.length
  let part := if rest.head? = some '.' then (rest.drop 1).takeWhile Char.isDigit else []
  let rest := if rest.head? = some '.' then rest.drop (part.length + 1) else rest
  let digits := (whole ++ part).dropWhile (· = '0')
  let zeros := (whole ++ part).length - digits.length
  if whole ++ part = [] then none
  else (readExponent rest).map fun exponent => (dropZeros digits, whole.length - zeros + exponent)

def isFinite : List Char × Int → Bool
  | (digits, point) => digits = [] || point ≤ 308

def isNumberKey (text : Text) : Bool :=
  let text := if text.head? = some '-' && text ≠ ['-', '0'] then text.drop 1 else text
  match readDecimal text with
  | none => false
  | some ([], _) => text = ['0']
  | some (digits, point) => isFinite (digits, point) && point > -300 && writeNumber digits point = text

def isNumberText (text : Text) : Bool :=
  let isSpace (c : Char) := c = ' ' || c = '\t'
  let bare := ((text.dropWhile isSpace).reverse.dropWhile isSpace).reverse
  let areAll (digits : List Char) (known : String) := digits ≠ [] && digits.all fun c => known.toList.contains c.toLower
  match bare with
  -- `Number(' ')` is 0
  | [] => text ≠ []
  | '0' :: 'x' :: digits | '0' :: 'X' :: digits => areAll digits "0123456789abcdef"
  | '0' :: 'o' :: digits | '0' :: 'O' :: digits => areAll digits "01234567"
  | '0' :: 'b' :: digits | '0' :: 'B' :: digits => areAll digits "01"
  | '+' :: rest | '-' :: rest => (readDecimal rest).any isFinite
  | rest => (readDecimal rest).any isFinite

/-! ## Reading -/

structure Input where
  bytes : ByteArray
  place : Nat := 0

abbrev Reader := StateM Input

def peek : Reader Char := do
  let input ← get
  return if h : input.place < input.bytes.size then Char.ofNat input.bytes[input.place].toNat else '\n'

def skip : Reader Unit := modify fun input => { input with place := input.place + 1 }

def next : Reader Char := do
  let c ← peek
  skip
  return c

partial def readUntil (stop : Char) (found : List Char := []) : Reader Text := do
  let c ← next
  if c = stop || c = '\n' then return found.reverse else readUntil stop (c :: found)

partial def readInt : Reader Int := do
  let text ← readUntil ';'
  return (String.ofList text).toInt?.getD 0

partial def readAll {α : Type} (stop : Char) (one : Reader α) (found : Array α := #[]) : Reader (List α) := do
  let c ← peek
  if c = stop || c = '\n' then
    skip
    return found.toList
  readAll stop one (found.push (← one))

instance : Inhabited Value := ⟨.undefined⟩

def readKind : Reader Kind := do
  match ← next with
  | 'd' => return .date
  | 'D' => return .brokenDate
  | 'r' => return .regExp
  | 'y' => return .bytes
  | 'b' => return .blob
  | 'f' => return .file
  | 's' => return .stream
  | 'F' => return .function
  | 'C' => return .channel
  | 'W' => return .broadcast
  | c => return .package [c]

def readKey : Reader Text := do
  skip
  readUntil '"'

partial def readValue : Reader Value := do
  match ← next with
  | 'n' => return .null
  | 't' => return .boolean true
  | 'f' => return .boolean false
  | 'N' => return .number (.finite (← readInt))
  | 'I' => return .number .infinite
  | 'M' => return .number .nan
  | 'b' => return .bigint (← readInt)
  | '"' => return .string (← readUntil '"')
  | 'o' => return .opaque (← readKind) (← readInt).toNat
  | '[' => return .list (← readAll ']' readValue)
  | '{' => return .object (← readAll '}' do return (← readKey, ← readValue))
  | '<' => return .map (← readAll '>' do return (← readValue, ← readValue))
  | '(' => return .set (← readAll ')' readValue)
  | _ => return .undefined

def readScalar : Reader Scalar := do
  match ← next with
  | 's' => return .string
  | 'n' => return .number
  | 'b' => return .boolean
  | 'i' => return .bigint
  | 'u' => return .undefined
  | '0' => return .null
  | 'a' => return .any
  | 'x' => return .never
  | 'e' => return .nonNullish
  | 'o' => return .nonPrimitive
  | 'N' => return .numericString
  | 'd' => return .date
  | 'r' => return .regExp
  | 'y' => return .uint8Array
  | 'f' => return .file
  | 'B' => return .blob
  | 'S' => return .readableStream
  | 'F' => return .function
  | 'C' => return .channel
  | 'W' => return .broadcast
  | 'I' => return .instance
  | c => return .package [c]

def readRef : Reader Ref := do
  if (← next) = '@' then return .name (← readScalar) else return .place (← readInt).toNat

def readPlaceholder : Reader Placeholder := do
  match ← next with
  | 'n' => return .number
  | 'i' => return .bigint
  | _ => return .string

def readRefs : Reader (List Ref) := do
  skip
  readAll ']' readRef

def readTypes : Reader (List (Text × Ref)) := do
  skip
  readAll '}' do return (← readKey, ← readRef)

def readEntry : Reader Entry := do
  match ← next with
  | 'c' => match ← readValue with
    | .string s => return .const (.string s)
    | .number (.finite n) => return .const (.number n)
    | .boolean b => return .const (.boolean b)
    | .bigint n => return .const (.bigint n)
    | _ => return .unreadable
  | 'T' =>
    let start ← readKey
    let parts ← readAll '!' do return (← readPlaceholder, ← readKey)
    return .template start parts (← readPlaceholder) (← readKey)
  | 'O' =>
    let types ← readTypes
    skip
    return .object types (← readAll ']' do return (← readRef, ← readRef))
  | 'L' =>
    let first ← readRefs
    let rest ← readRefs
    return .list first rest.head? (← readRefs)
  | 'M' => return .map (← readRef)
  | 'S' => return .set (← readRef)
  | 'U' => return .union (← readRefs)
  | 'V' => return .live (← readRef) (← readTypes)
  | _ => return .unreadable

/-! ## Writing -/

def writeKind : Kind → String
  | .date => "d"
  | .brokenDate => "D"
  | .regExp => "r"
  | .bytes => "y"
  | .blob => "b"
  | .file => "f"
  | .stream => "s"
  | .function => "F"
  | .channel => "C"
  | .broadcast => "W"
  | .package name => String.ofList name

partial def writeValue (out : String) : Value → String
  | .undefined => out ++ "u"
  | .null => out ++ "n"
  | .boolean true => out ++ "t"
  | .boolean false => out ++ "f"
  | .number (.finite n) => out ++ "N" ++ toString n ++ ";"
  | .number .infinite => out ++ "I"
  | .number .nan => out ++ "M"
  | .bigint n => out ++ "b" ++ toString n ++ ";"
  | .string s => out ++ "\"" ++ String.ofList s ++ "\""
  | .opaque kind id => out ++ "o" ++ writeKind kind ++ toString id ++ ";"
  | .list items => items.foldl writeValue (out ++ "[") ++ "]"
  | .object fields =>
    fields.foldl (fun out (k, v) => writeValue (out ++ "\"" ++ String.ofList k ++ "\"") v) (out ++ "{") ++ "}"
  | .map entries => entries.foldl (fun out (k, v) => writeValue (writeValue out k) v) (out ++ "<") ++ ">"
  | .set items => items.foldl writeValue (out ++ "(") ++ ")"

/-- `made` of `text.ts`: not the last of the three of a kind -/
def facts : Facts := { isNumberText, isNumberKey, made := fun _ id => id % 10 ≠ 2 }

/-- Enough for each value that `compare.ts` makes: see `ends` -/
def fuel : Nat := 400

/-- `accepted by the automatic checks|what shield.type returns|the live values, each with the place of its type` -/
def answer (table : Table) (v : Value) : String :=
  let accepted := match read facts table false fuel (.place 0) v with
    | .running => "?"
    | .refused => "0"
    | .gets _ => "1"
  match read facts table true fuel (.place 0) v with
  | .running => "?"
  | .refused => accepted ++ "|0|"
  | .gets w =>
    let found := (findLiveTypes facts table fuel (.place 0) v).getD []
    let pairs := found.filterMap fun (_, u, n) => match u with
      | .opaque _ id => some (id, n)
      | _ => none
    let pairs := (pairs.mergeSort fun a b => a.1 < b.1 ∨ (a.1 = b.1 ∧ a.2 ≤ b.2)).eraseReps
    writeValue (accepted ++ "|") w ++ "|" ++ ",".intercalate (pairs.map fun (id, n) => s!"{id}:{n}")

/-- For a line `L`: what a page sends as `a`, for a live value whose types are at these places -/
def answerLater (table : Table) (ns : List Nat) (v : Value) : String :=
  match checkLater facts table fuel ns ['a'] v with
  | .running => "?"
  | .refused => "0"
  | .gets _ => "1"

partial def run (stdin stdout : IO.FS.Stream) (table : Table) : IO Unit := do
  let line ← stdin.getLine
  if line.isEmpty then return
  let input : Input := { bytes := line.toUTF8, place := 1 }
  match line.front with
  | 'T' =>
    let entries := ((readAll '\n' readEntry).run input).1.toArray
    run stdin stdout fun n => entries.getD n .unreadable
  | 'V' => stdout.putStr ((answer table (readValue.run input).1).push '\n')
  | 'L' =>
    let (ns, input) := (skip *> readAll ']' readInt : Reader (List Int)).run input
    stdout.putStr ((answerLater table (ns.map Int.toNat) (readValue.run input).1).push '\n')
  | 'N' =>
    let text := (readKey.run input).1
    stdout.putStr s!"{(isNumberText text).toNat}{(isNumberKey text).toNat}\n"
  | _ => stdout.flush
  run stdin stdout table

def main : IO Unit := do
  run (← IO.getStdin) (← IO.getStdout) fun _ => .unreadable
