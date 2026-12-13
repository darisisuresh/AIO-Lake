import unittest
from controls import run, shift, query
class Controls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data=run(7319)
    def test_footprint(self):
        b,i,c=[self.data[k]['bytes'] for k in ('base','index','combined')]
        self.assertLess(b,i)
        self.assertLess(i,c)
    def test_plan(self):
        self.assertEqual(self.data['index']['plan'],self.data['combined']['plan'])
    def test_pairs(self):
        for name in ('index','combined'):
            for series in self.data[name]['samples'].values():
                self.assertEqual(len(series),40)
                self.assertTrue(all(t>0 for t in series))
    def test_shift(self):
        self.assertEqual(shift()[0],.8)
        self.assertAlmostEqual(shift()[-1],.14375)
    def test_routing(self):
        self.assertIn('recent',query('recent'))
        self.assertIn('events',query('customer'))
