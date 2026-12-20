/*
 * "On this page": builds the right-hand list from the page's h2/h3 headings that have an id,
 * and highlights the section being read as the page scrolls.
 */
document.addEventListener('DOMContentLoaded', function () {
  var toc = document.querySelector('.toc')
  var main = document.querySelector('main')
  if (!toc || !main) return
  var headings = Array.prototype.slice.call(main.querySelectorAll('h2[id], h3[id]'))
  if (headings.length < 2) return // nothing worth a list; the column stays empty

  var title = document.createElement('p')
  title.className = 'toc-title'
  title.textContent = 'On this page'
  var list = document.createElement('ol')
  var links = headings.map(function (h) {
    var li = document.createElement('li')
    li.className = 'toc-' + h.tagName.toLowerCase()
    var a = document.createElement('a')
    a.href = '#' + h.id
    a.textContent = h.textContent
    li.appendChild(a)
    list.appendChild(li)
    return a
  })
  toc.appendChild(title)
  toc.appendChild(list)
  toc.hidden = false

  // The current section is the last heading that has scrolled past the line just under the top bar
  var current = -1
  function update() {
    var line = 120
    var index = 0
    for (var i = 0; i < headings.length; i++) {
      if (headings[i].getBoundingClientRect().top <= line) index = i
      else break
    }
    // At the very bottom, the last heading may never reach the line: mark it once the page ends
    if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 2) index = headings.length - 1
    if (index === current) return
    if (current >= 0) links[current].removeAttribute('aria-current')
    links[index].setAttribute('aria-current', 'true')
    current = index
  }
  var queued = false
  window.addEventListener('scroll', function () {
    if (queued) return
    queued = true
    requestAnimationFrame(function () { queued = false; update() })
  }, { passive: true })
  window.addEventListener('resize', update)
  update()
})
