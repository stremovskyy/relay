"use strict";
const uk = document.documentElement.lang === "uk";
const byId = id => document.getElementById(id);
const a = byId("a"), b = byId("b"), fault = byId("fault");
const text = (id, value) => { byId(id).textContent = value; };
const inputs = [a, b, fault, byId("run")];

function reset() {
  [a, b].forEach((field, i) => {
    const id = i ? "second" : "first";
    text(id, field.validity.valid ? field.valueAsNumber + "²" : "–");
    byId(id).classList.remove("done");
  });
  byId("total").classList.remove("busy");
  ["result","squares","sums"].forEach(id => text(id, "–"));
  text("message", (uk ? "Готово до запуску в браузері." : "Ready to run locally in your browser."));
}
byId("demo").addEventListener("input", reset);
byId("demo").addEventListener("submit", event => {
  event.preventDefault();
  reset();
  const numbers = [a.valueAsNumber, b.valueAsNumber];
  const done = new Set();
  inputs.forEach(input => { input.disabled = true; });
  text("message", (uk ? "Запускаємо Relay у браузері…" : "Starting Relay in this browser…"));
  let worker;
  const timer = setTimeout(() => finish((uk ? "Час вичерпано. Спробуйте ще раз або запустіть приклад локально." : "Timed out. Try again or run the Go example below.")), 30000);
  function finish(message) {
    clearTimeout(timer);
    worker?.terminate();
    text("message", message);
    byId("total").classList.remove("busy");
    inputs.forEach(input => { input.disabled = false; });
  }
  const failed = () => finish((uk ? "Не вдалося запустити демо. Скористайтеся командами нижче." : "Couldn’t run here. Try the Go example below."));
  try {
    worker = new Worker("./worker.js");
    worker.onerror = failed;
    worker.onmessage = ({ data: {event, value} }) => {
      switch (event) {
        case "square": {
          const index = numbers.findIndex((n,i) => n === value && !done.has(i));
          if (index === -1) return failed();
          done.add(index);
          const id = index ? "second" : "first";
          text(id, value + "² = " + value * value);
          byId(id).classList.add("done");
          text("squares",done.size);
          break;
        }
        case "sum": case "attempts": text("sums",value); break;
        case "busy":
          text("message",(uk ? "Збій додавання. Використовуємо збережені квадрати…" : "Sum failed. Retrying with the saved squares…"));
          text("result",uk ? "збій" : "busy");
          byId("total").classList.add("busy");
          break;
        case "calls": text("squares",value); break;
        case "result":
          text("result", value);
          finish(fault.checked ? (uk ? "Готово. Лише додавання виконано двічі." : "Done. Only the sum ran twice.") : (uk ? "Готово. Усі кроки пройшли з першої спроби." : "Done. Every step succeeded on its first attempt."));
          break;
        default: failed();
      }
    };
    worker.postMessage({a:numbers[0],b:numbers[1],retry:fault.checked});
  } catch { failed(); }
});
reset();
